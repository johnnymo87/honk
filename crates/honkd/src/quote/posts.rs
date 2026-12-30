//! Fetches delivered `./sw say` posts for a session from the local pigeon daemon
//! (`GET /goose/sessions/:sessionId/posts`) so `_honk/quote` can include them in place by time.

use serde::Deserialize;
use std::path::PathBuf;
use std::time::Duration;

const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// One delivered `./sw say` post recorded by pigeon.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Post {
    /// Stable post identifier (e.g. `post_<uuid>`), usable as `lastReplyId` / `Pick::After`.
    pub id: String,
    pub text: String,
    /// Delivery timestamp in epoch milliseconds UTC.
    pub created_at: i64,
}

impl Post {
    /// Delivery timestamp truncated to unix seconds (matching goose's `_meta.goose.created`).
    pub fn created_secs(&self) -> i64 {
        self.created_at.div_euclid(1000)
    }
}

#[derive(Deserialize)]
struct PostsResponse {
    posts: Vec<Post>,
}

/// HTTP client for pigeon's `GET /goose/sessions/:sessionId/posts` endpoint.
#[derive(Clone, Debug)]
pub struct PostsClient {
    base_url: String,
    token_file: Option<PathBuf>,
    http: reqwest::Client,
}

impl PostsClient {
    pub fn new(base_url: String, token_file: Option<PathBuf>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .build()
            .expect("reqwest client");
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            token_file,
            http,
        }
    }

    /// Fetches delivered posts for `session_id` (goose native session id or pigeon `gse_...` id).
    /// Returns `Err` with a concise human-readable reason if pigeon is unreachable, returns a
    /// non-200 status (including 404 on an older pigeon without the route), or returns invalid JSON.
    pub async fn fetch(
        &self,
        session_id: &str,
        since_ms: Option<i64>,
    ) -> Result<Vec<Post>, String> {
        let mut url = format!("{}/goose/sessions/{session_id}/posts", self.base_url);
        if let Some(ms) = since_ms {
            url.push_str(&format!("?since_ms={ms}"));
        }
        let mut req = self.http.get(&url);
        if let Some(path) = &self.token_file {
            let raw = tokio::fs::read_to_string(path)
                .await
                .map_err(|e| format!("reading pigeon token file: {e}"))?;
            let token = raw.trim();
            if !token.is_empty() {
                req = req.bearer_auth(token);
            }
        }
        let resp = req.send().await.map_err(|e| {
            if e.is_timeout() {
                "pigeon timed out".to_string()
            } else if e.is_connect() {
                "pigeon unreachable".to_string()
            } else {
                format!("pigeon request failed: {e}")
            }
        })?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err("pigeon does not support /goose/sessions/:id/posts (404)".into());
        }
        if !status.is_success() {
            return Err(format!("pigeon returned HTTP {}", status.as_u16()));
        }
        let parsed: PostsResponse = resp
            .json()
            .await
            .map_err(|e| format!("invalid response from pigeon: {e}"))?;
        Ok(parsed.posts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::Query;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    async fn spawn_mock(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn fetches_posts_with_bearer_auth_and_since_ms() {
        let seen = Arc::new(Mutex::new((None::<String>, None::<String>)));
        let seen_c = seen.clone();
        let app = Router::new().route(
            "/goose/sessions/{sid}/posts",
            get(
                move |headers: HeaderMap, Query(q): Query<HashMap<String, String>>| {
                    let seen = seen_c.clone();
                    async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        *seen.lock().unwrap() = (auth, q.get("since_ms").cloned());
                        axum::Json(json!({
                            "posts": [
                                { "id": "post_1", "text": "hello", "created_at": 1_798_656_780_123_i64 }
                            ]
                        }))
                    }
                },
            ),
        );
        let url = spawn_mock(app).await;
        let dir = tempfile::tempdir().unwrap();
        let tok = dir.path().join("tok");
        std::fs::write(&tok, "secret-token\n").unwrap();

        let client = PostsClient::new(url, Some(tok));
        let posts = client
            .fetch("20261104_3", Some(1_798_656_000_000))
            .await
            .unwrap();
        assert_eq!(
            posts,
            vec![Post {
                id: "post_1".into(),
                text: "hello".into(),
                created_at: 1_798_656_780_123,
            }]
        );
        assert_eq!(posts[0].created_secs(), 1_798_656_780);
        let (auth, since) = seen.lock().unwrap().clone();
        assert_eq!(auth.as_deref(), Some("Bearer secret-token"));
        assert_eq!(since.as_deref(), Some("1798656000000"));
    }

    #[tokio::test]
    async fn reports_404_500_and_unreachable_as_errors() {
        let app = Router::new()
            .route(
                "/goose/sessions/err500/posts",
                get(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
            )
            .route(
                "/goose/sessions/empty/posts",
                get(|| async { axum::Json(json!({ "posts": [] })) }),
            );
        let url = spawn_mock(app).await;
        let client = PostsClient::new(url, None);

        assert!(client.fetch("empty", None).await.unwrap().is_empty());
        let e404 = client.fetch("missing_route_404", None).await.unwrap_err();
        assert!(e404.contains("404"), "{e404}");
        let e500 = client.fetch("err500", None).await.unwrap_err();
        assert!(e500.contains("500"), "{e500}");

        // Unreachable port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = listener.local_addr().unwrap();
        drop(listener);
        let dead = PostsClient::new(format!("http://{dead_addr}"), None);
        let err = dead.fetch("any", None).await.unwrap_err();
        assert!(
            err.contains("unreachable") || err.contains("failed"),
            "{err}"
        );
    }
}
