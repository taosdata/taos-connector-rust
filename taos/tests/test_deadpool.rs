// Copyright (c) 2025 TAOS Data, Inc.
//
// SPDX-License-Identifier: MIT
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

#[cfg(all(feature = "optin", feature = "deadpool"))]
#[tokio::test]
async fn test_deadpool_optin() -> anyhow::Result<()> {
    use taos::*;

    let pool = TaosBuilder::from_dsn("taos://localhost:6030")?.pool()?;
    let taos = pool.get().await?;
    taos.exec_many([
        "drop database if exists test_1752561201",
        "create database test_1752561201",
        "use test_1752561201",
        "create table t0(ts timestamp, c1 int)",
        "insert into t0 values(now, 1)",
        "drop database test_1752561201",
    ])
    .await?;

    Ok(())
}

#[cfg(all(feature = "optin", feature = "ws", feature = "deadpool"))]
#[tokio::test]
async fn test_deadpool_optin2() -> anyhow::Result<()> {
    use taos::*;

    let pool = TaosBuilder::from_dsn("taos://localhost:6030")?.pool()?;
    let taos = pool.get().await?;
    taos.exec_many([
        "drop database if exists test_1752561305",
        "create database test_1752561305",
        "use test_1752561305",
        "create table t0(ts timestamp, c1 int)",
        "insert into t0 values(now, 1)",
        "drop database test_1752561305",
    ])
    .await?;

    Ok(())
}

#[cfg(all(feature = "ws", feature = "deadpool"))]
#[tokio::test]
async fn test_deadpool_ws() -> anyhow::Result<()> {
    use taos::*;

    let pool = TaosBuilder::from_dsn("ws://localhost:6041")?.pool()?;
    let taos = pool.get().await?;
    taos.exec_many([
        "drop database if exists test_1752561357",
        "create database test_1752561357",
        "use test_1752561357",
        "create table t0(ts timestamp, c1 int)",
        "insert into t0 values(now, 1)",
        "drop database test_1752561357",
    ])
    .await?;

    Ok(())
}

#[cfg(all(feature = "ws", feature = "optin", feature = "deadpool"))]
#[tokio::test]
async fn test_deadpool_ws2() -> anyhow::Result<()> {
    use taos::*;

    let pool = TaosBuilder::from_dsn("ws://localhost:6041")?.pool()?;
    let taos = pool.get().await?;
    taos.exec_many([
        "drop database if exists test_1752561405",
        "create database test_1752561405",
        "use test_1752561405",
        "create table t0(ts timestamp, c1 int)",
        "insert into t0 values(now, 1)",
        "drop database test_1752561405",
    ])
    .await?;

    Ok(())
}

#[cfg(all(feature = "ws", feature = "deadpool"))]
#[cfg(test)]
mod websocket_recycle {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use futures::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use taos::{AsyncQueryable, AsyncTBuilder, TaosBuilder};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;
    use tokio::task::{JoinHandle, JoinSet};
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::Message;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);
    const UNANSWERED_QUERY: &str = "SELECT 4020";

    #[derive(Clone, Copy)]
    enum Reconnect {
        Accept,
        Pause,
        Reject,
    }

    #[derive(Default)]
    struct State {
        connections: AtomicUsize,
        queries: AtomicUsize,
        close_initial: Notify,
        reconnect_started: Notify,
        resume_reconnect: Notify,
    }

    struct Server {
        address: SocketAddr,
        state: Arc<State>,
        task: JoinHandle<anyhow::Result<()>>,
    }

    impl Server {
        async fn start(reconnect: Reconnect) -> anyhow::Result<Self> {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
            let address = listener.local_addr()?;
            let state = Arc::new(State::default());
            let task = tokio::spawn({
                let state = state.clone();
                async move {
                    let mut handlers = JoinSet::new();
                    loop {
                        tokio::select! {
                            accepted = listener.accept() => {
                                let (stream, _) = accepted?;
                                let index = state.connections.fetch_add(1, Ordering::Relaxed);
                                handlers.spawn(serve_connection(stream, index, state.clone(), reconnect));
                            }
                            joined = handlers.join_next(), if !handlers.is_empty() => {
                                joined.unwrap()??;
                            }
                        }
                    }
                }
            });
            Ok(Self {
                address,
                state,
                task,
            })
        }

        fn builder(&self, conn_timeout: u64) -> taos::RawResult<TaosBuilder> {
            let address = self.address;
            TaosBuilder::from_dsn(format!(
                "ws://{address}?conn_timeout={conn_timeout}&read_timeout=1&conn_retries=0"
            ))
        }

        async fn trigger_reconnect(&self) -> anyhow::Result<()> {
            self.state.close_initial.notify_one();
            timeout(TEST_TIMEOUT, self.state.reconnect_started.notified()).await?;
            Ok(())
        }

        fn assert_pool_activity(&self, connections: usize, queries: usize) {
            assert_eq!(self.state.connections.load(Ordering::Relaxed), connections);
            assert_eq!(self.state.queries.load(Ordering::Relaxed), queries);
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn serve_connection(
        stream: TcpStream,
        index: usize,
        state: Arc<State>,
        reconnect: Reconnect,
    ) -> anyhow::Result<()> {
        if index == 1 {
            state.reconnect_started.notify_one();
            match reconnect {
                Reconnect::Accept => {}
                Reconnect::Pause => state.resume_reconnect.notified().await,
                Reconnect::Reject => return Ok(()),
            }
        }

        let mut ws = tokio_tungstenite::accept_async(stream).await?;
        loop {
            let message = tokio::select! {
                _ = state.close_initial.notified(), if index == 0 => {
                    ws.send(Message::Close(None)).await?;
                    std::future::pending::<()>().await;
                    return Ok(());
                }
                incoming = ws.next() => incoming,
            };
            let Some(message) = message else {
                return Ok(());
            };
            match message? {
                Message::Text(text) => {
                    let request: Value = serde_json::from_str(&text)?;
                    let action = request["action"].as_str().unwrap();
                    let req_id = request["args"]["req_id"].as_u64().unwrap_or_default();
                    let response = match action {
                        "version" => json!({
                            "code": 0, "message": "", "action": "version",
                            "req_id": req_id, "version": "3.0"
                        }),
                        "conn" => json!({
                            "code": 0, "message": "", "action": "conn", "req_id": req_id
                        }),
                        "query" => {
                            state.queries.fetch_add(1, Ordering::Relaxed);
                            if request["args"]["sql"] == UNANSWERED_QUERY {
                                continue;
                            }
                            json!({
                                "code": 1, "action": "query", "req_id": req_id,
                                "message": "mock query rejected"
                            })
                        }
                        _ => anyhow::bail!("unexpected WebSocket request action {action}"),
                    };
                    ws.send(Message::Text(response.to_string())).await?;
                }
                Message::Ping(_) => ws.flush().await?,
                Message::Close(_) if matches!(reconnect, Reconnect::Accept) => {
                    ws.flush().await?;
                    return Ok(());
                }
                Message::Close(_) => {
                    ws.close(None).await?;
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    #[tokio::test]
    async fn reuses_healthy_connection_without_sql_and_preserves_query_errors() -> anyhow::Result<()>
    {
        let server = Server::start(Reconnect::Reject).await?;
        let pool = server.builder(2)?.pool()?;

        drop(timeout(TEST_TIMEOUT, pool.get()).await??);
        let conn = timeout(TEST_TIMEOUT, pool.get()).await??;
        server.assert_pool_activity(1, 0);

        let error = conn
            .exec("SELECT 1")
            .await
            .expect_err("mock rejected the query");
        assert_eq!(error.code(), taos::Code::from(1));
        assert!(error.to_string().contains("mock query rejected"), "{error}");
        server.assert_pool_activity(1, 1);
        Ok(())
    }

    #[tokio::test]
    async fn replaces_connection_with_an_unanswered_request() -> anyhow::Result<()> {
        let server = Server::start(Reconnect::Accept).await?;
        let pool = server.builder(2)?.pool()?;
        let conn = timeout(TEST_TIMEOUT, pool.get()).await??;

        let error = timeout(TEST_TIMEOUT, conn.exec(UNANSWERED_QUERY))
            .await?
            .expect_err("the server must leave the query unanswered");
        assert_eq!(error.code(), taos::Code::from(0xE004));
        server.assert_pool_activity(1, 1);
        drop(conn);

        drop(timeout(TEST_TIMEOUT, pool.get()).await??);
        server.assert_pool_activity(2, 1);
        Ok(())
    }

    #[tokio::test]
    async fn waits_for_reconnect_and_reuses_the_connection() -> anyhow::Result<()> {
        let server = Server::start(Reconnect::Pause).await?;
        let pool = server.builder(2)?.pool()?;
        drop(timeout(TEST_TIMEOUT, pool.get()).await??);
        server.trigger_reconnect().await?;

        let checkout = pool.get();
        tokio::pin!(checkout);
        assert!(timeout(Duration::from_millis(50), &mut checkout)
            .await
            .is_err());

        server.state.resume_reconnect.notify_one();
        drop(timeout(TEST_TIMEOUT, checkout).await??);
        server.assert_pool_activity(2, 0);
        Ok(())
    }

    #[tokio::test]
    async fn replaces_connection_after_failed_reconnect() -> anyhow::Result<()> {
        let server = Server::start(Reconnect::Reject).await?;
        let pool = server.builder(2)?.pool()?;
        drop(timeout(TEST_TIMEOUT, pool.get()).await??);
        server.trigger_reconnect().await?;

        drop(timeout(TEST_TIMEOUT, pool.get()).await??);
        server.assert_pool_activity(3, 0);
        Ok(())
    }

    #[tokio::test]
    async fn replaces_connection_when_waiting_for_reconnect_times_out() -> anyhow::Result<()> {
        let server = Server::start(Reconnect::Pause).await?;
        let pool = server.builder(1)?.pool()?;
        drop(timeout(TEST_TIMEOUT, pool.get()).await??);
        server.trigger_reconnect().await?;

        let checkout = pool.get();
        tokio::pin!(checkout);
        assert!(timeout(Duration::from_millis(50), &mut checkout)
            .await
            .is_err());

        drop(timeout(TEST_TIMEOUT, checkout).await??);
        server.assert_pool_activity(3, 0);
        Ok(())
    }
}
