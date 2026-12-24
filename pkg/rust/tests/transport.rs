use flamedb::{Client, Error, GetOptions, WriteOptions};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn authenticated_pair(deadline: Duration) -> (Client, BufReader<TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, socket) = tokio::join!(
        Client::connect_with_timeout(address, "test-key", deadline),
        async {
            let mut socket = BufReader::new(listener.accept().await.unwrap().0);
            send(&mut socket, "{\"auth\":").await;
            send(&mut socket, "\"required\"}\n").await;
            assert_eq!(receive(&mut socket).await, "AUTH test-key\n");
            send(&mut socket, "{\"auth\":\"ok\"}\n").await;
            socket
        },
    );
    (client.unwrap(), socket)
}

async fn receive(socket: &mut BufReader<TcpStream>) -> String {
    let mut line = String::new();
    timeout(Duration::from_secs(5), socket.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    line
}

async fn send(socket: &mut BufReader<TcpStream>, frame: &str) {
    socket.get_mut().write_all(frame.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn rejects_invalid_framing_and_preserves_a_legacy_timestamp() {
    let (mut client, mut socket) = authenticated_pair(Duration::from_secs(5)).await;
    for query in [
        "GET kills\nWRITE kills 1",
        " AUTH test-key",
        "WRITE_BATCH QUORUM",
    ] {
        assert!(matches!(
            client.execute(query).await,
            Err(Error::InvalidInput(_))
        ));
    }

    let (reply, _) = tokio::join!(client.execute("GET forbidden"), async {
        assert_eq!(receive(&mut socket).await, "GET forbidden\n");
        send(&mut socket, "{\"error\":\"permission denied\"}\n").await;
    });
    assert!(matches!(reply, Err(Error::Server(message)) if message == "permission denied"));

    let options = GetOptions::default();
    let (reply, _) = tokio::join!(client.get(&["kills"], &options), async {
        assert_eq!(receive(&mut socket).await, "GET kills\n");
        send(
            &mut socket,
            "{\"events\":[{\"Timestamp\":1704067200000000001,\"Metric\":\"kills\",",
        )
        .await;
        send(&mut socket, "\"Value\":1,\"Tags\":null}]}\n").await;
    });
    let event = reply.unwrap().events.remove(0);
    assert_eq!(event.timestamp, 1_704_067_200_000_000_001);
    assert!(event.tags.is_empty());
}

#[tokio::test]
async fn timed_out_write_closes_connection_without_replay() {
    let (mut client, mut socket) = authenticated_pair(Duration::from_secs(1)).await;
    let options = WriteOptions::default();
    let (reply, _) = tokio::join!(client.write("kills", 1.0, &options), async {
        assert_eq!(receive(&mut socket).await, "WRITE kills 1e0\n");
        assert!(receive(&mut socket).await.is_empty());
    });
    assert!(matches!(reply, Err(Error::Timeout)));
    assert!(matches!(
        client.execute("GET kills").await,
        Err(Error::Disconnected)
    ));
}

#[tokio::test]
async fn cancelling_a_pending_request_discards_its_socket() {
    let (mut client, mut socket) = authenticated_pair(Duration::from_secs(5)).await;
    {
        let request = client.execute("GET kills");
        tokio::pin!(request);
        tokio::select! {
            reply = &mut request => panic!("unexpected command completion: {reply:?}"),
            command = receive(&mut socket) => assert_eq!(command, "GET kills\n"),
        }
    }
    assert!(receive(&mut socket).await.is_empty());
    assert!(matches!(
        client.execute("GET kills").await,
        Err(Error::Disconnected)
    ));
}
