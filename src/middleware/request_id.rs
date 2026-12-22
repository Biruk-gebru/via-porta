use axum::http::HeaderValue;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::IntoResponse;

/// Middleware that ensures every request has a readable X-Request-ID header.
/// Keeps the client's id if it is valid text, otherwise sets a fresh UUID v4.
pub async fn check_and_inject_request_id(mut request: Request, next: Next) -> impl IntoResponse {
    let usable = request.headers().get("X-Request-ID").is_some_and(|v| v.to_str().is_ok());
    if !usable {
        let id = uuid::Uuid::new_v4().to_string();
        request.headers_mut().insert("X-Request-ID", HeaderValue::from_str(&id).unwrap());
    }
    next.run(request).await
}
#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::HeaderMap;
    use axum::middleware::from_fn;
    use axum::Router;
    use tower::ServiceExt;

    async fn id_seen_by_backend(id: Option<HeaderValue>) -> String {
        let app = Router::new()
            .fallback(|headers: HeaderMap| async move {
                headers.get("X-Request-ID").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default()
            })
            .layer(from_fn(check_and_inject_request_id));
        let mut request = Request::builder().uri("/").body(Body::empty()).unwrap();
        if let Some(id) = id {
            request.headers_mut().insert("X-Request-ID", id);
        }
        let response = app.oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn keeps_a_client_supplied_id() {
        assert_eq!(id_seen_by_backend(Some(HeaderValue::from_static("abc-123"))).await, "abc-123");
    }

    #[tokio::test]
    async fn generates_an_id_when_missing() {
        assert!(uuid::Uuid::parse_str(&id_seen_by_backend(None).await).is_ok());
    }

    #[tokio::test]
    async fn replaces_an_id_that_is_not_text_instead_of_panicking() {
        let crafted = HeaderValue::from_bytes(b"\xff\xfe").unwrap();
        assert!(uuid::Uuid::parse_str(&id_seen_by_backend(Some(crafted)).await).is_ok());
    }
}
