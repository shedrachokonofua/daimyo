//! Every test database is dropped when its test ends, however it ends, and one
//! test's leftovers never hold up another's.

use std::time::{Duration, Instant};

use daimyo_store::TestDatabase;
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
}

/// Runs `test` as a test runs: on a thread of its own, in a runtime that is
/// gone before the thread ends.
fn run_test<F: Future<Output = ()>>(
    test: impl FnOnce() -> F + Send + 'static,
) -> std::thread::Result<()> {
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(test());
    })
    .join()
}

async fn exists(url: &str) -> bool {
    let options: PgConnectOptions = url.parse().unwrap();
    let mut admin = PgConnection::connect(&base_url()).await.unwrap();
    sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)")
        .bind(options.get_database().unwrap())
        .fetch_one(&mut admin)
        .await
        .unwrap()
}

/// Starts a login to `url` and stops halfway: the server has asked for the
/// password and waits for it.
async fn half_login(url: &str) -> TcpStream {
    let options: PgConnectOptions = url.parse().unwrap();
    let mut socket = TcpStream::connect((options.get_host(), options.get_port()))
        .await
        .unwrap();
    let parameters = format!(
        "user\0{}\0database\0{}\0\0",
        options.get_username(),
        options.get_database().unwrap()
    );
    let length = u32::try_from(8 + parameters.len()).unwrap();
    socket.write_all(&length.to_be_bytes()).await.unwrap();
    // Protocol version 3.0.
    socket.write_all(&196_608_u32.to_be_bytes()).await.unwrap();
    socket.write_all(parameters.as_bytes()).await.unwrap();
    assert_eq!(socket.read_u8().await.unwrap(), b'R', "no login request");
    socket
}

/// `DROP DATABASE` waits for every connection on the server that is still
/// logging in, up to the server's login timeout of a minute.
#[test]
fn a_login_cut_off_by_the_end_of_a_test_does_not_delay_the_drop() {
    let (send, receive) = std::sync::mpsc::channel();
    run_test(move || async move {
        let database = TestDatabase::create(&base_url()).await.unwrap();
        let socket = half_login(&database.url).await;
        // Only the runtime's end closes the socket, as with a pool's.
        tokio::spawn(async move {
            let _socket = socket;
            std::future::pending::<()>().await;
        });
        send.send((database.url.clone(), Instant::now())).unwrap();
    })
    .unwrap();
    let (url, test_ended) = receive.recv().unwrap();
    let took = test_ended.elapsed();

    run_test(move || async move { assert!(!exists(&url).await, "{url} was left behind") }).unwrap();
    assert!(took < Duration::from_secs(30), "the drop waited: {took:?}");
}

#[test]
fn a_test_that_panics_drops_its_database() {
    let (send, receive) = std::sync::mpsc::channel();
    let result = run_test(move || async move {
        let database = TestDatabase::create(&base_url()).await.unwrap();
        assert!(exists(&database.url).await);
        send.send(database.url.clone()).unwrap();
        panic!("on purpose");
    });
    assert!(result.is_err());

    let url = receive.recv().unwrap();
    run_test(move || async move { assert!(!exists(&url).await, "{url} was left behind") }).unwrap();
}
