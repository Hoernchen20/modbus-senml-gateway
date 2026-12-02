mod common;

use std::time::Duration;

use common::{
    by_point, collect_for, collect_msgs_for, device, key, next_reading, register_value,
    MockTcpServer, ServerMode, UnitBehavior,
};
use modbus_senml_gateway::config::schema::{
    BlockConfig, ConnectionConfig, DataType, DeviceConfig, Function, PointConfig, Transport,
    WordOrder,
};
use modbus_senml_gateway::modbus::poller::run_connection;
use modbus_senml_gateway::status::{StatusEvent, StatusReporter, STATUS_CHANNEL_CAPACITY};
use modbus_senml_gateway::types::{PollerMsg, TextReading};
use tokio::sync::mpsc;

fn connection(server: &MockTcpServer, devices: Vec<DeviceConfig>) -> ConnectionConfig {
    ConnectionConfig {
        id: "tcp-test".to_string(),
        transport: Transport::Tcp {
            host: server.addr.ip().to_string(),
            port: server.addr.port(),
        },
        poll_interval_secs: 1,
        io_timeout_ms: 200,
        reconnect_backoff_min_secs: 1,
        reconnect_backoff_max_secs: 2,
        devices,
    }
}

fn status_channel() -> (StatusReporter, mpsc::Receiver<StatusEvent>) {
    let (tx, rx) = mpsc::channel(STATUS_CHANNEL_CAPACITY);
    (StatusReporter::new(tx), rx)
}

fn drain(rx: &mut mpsc::Receiver<StatusEvent>) -> Vec<StatusEvent> {
    std::iter::from_fn(|| rx.try_recv().ok()).collect()
}

fn device_ok(device: &str) -> StatusEvent {
    StatusEvent::DeviceOk {
        connection_id: "tcp-test".to_string(),
        device_id: device.to_string(),
    }
}

fn device_problem(device: &str, reason: &str) -> StatusEvent {
    StatusEvent::DeviceProblem {
        connection_id: "tcp-test".to_string(),
        device_id: device.to_string(),
        reason: reason.to_string(),
    }
}

#[tokio::test]
async fn multiple_devices_on_one_connection_are_polled_and_decoded() {
    let server = MockTcpServer::start().await;
    let (tx, mut rx) = mpsc::channel(64);
    let (status, mut status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(
        connection(&server, vec![device("meter1", 1), device("meter2", 2)]),
        tx,
        status,
    ));

    // First tick fires immediately after connect.
    let readings = collect_for(&mut rx, Duration::from_millis(500)).await;
    let values = by_point(&readings);

    assert_eq!(values.len(), 4, "got {readings:?}");
    assert_eq!(
        values[&key("meter1", "holding")],
        register_value(1, 0x03, 10) as f64
    );
    assert_eq!(
        values[&key("meter1", "input")],
        register_value(1, 0x04, 20) as f64
    );
    assert_eq!(
        values[&key("meter2", "holding")],
        register_value(2, 0x03, 10) as f64
    );
    assert_eq!(
        values[&key("meter2", "input")],
        register_value(2, 0x04, 20) as f64
    );
    assert_eq!(server.accepts().len(), 1);
    assert_eq!(
        drain(&mut status_rx),
        [
            StatusEvent::ConnectionUp {
                connection_id: "tcp-test".to_string()
            },
            device_ok("meter1"),
            device_ok("meter2"),
        ]
    );

    poller.abort();
}

#[tokio::test]
async fn modbus_exception_skips_only_that_device_and_keeps_connection() {
    let server = MockTcpServer::start().await;
    server.set_unit(1, UnitBehavior::Exception(0x02)); // illegal data address
    let (tx, mut rx) = mpsc::channel(64);
    let (status, mut status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(
        connection(&server, vec![device("meter1", 1), device("meter2", 2)]),
        tx,
        status,
    ));

    // Two ticks' worth.
    let msgs = collect_msgs_for(&mut rx, Duration::from_millis(1500)).await;
    let ok = PollerMsg::DeviceOk {
        device_id: "meter2".to_string(),
    };
    // The uplink's `online` follows the same per-tick result as the status file.
    assert_eq!(
        msgs.iter()
            .filter(|m| matches!(m, PollerMsg::DeviceOk { .. }))
            .collect::<Vec<_>>(),
        [&ok, &ok],
        "{msgs:?}"
    );
    let readings: Vec<_> = msgs
        .into_iter()
        .filter_map(|m| match m {
            PollerMsg::Reading(r) => Some(r),
            PollerMsg::Text(_) | PollerMsg::DeviceOk { .. } => None,
        })
        .collect();

    assert!(
        readings.iter().all(|r| r.point_id.device == "meter2"),
        "got {readings:?}"
    );
    assert_eq!(
        readings.len(),
        4,
        "meter2's two points on each of two ticks"
    );
    assert_eq!(
        server.accepts().len(),
        1,
        "an exception must not trigger a reconnect"
    );
    let events = drain(&mut status_rx);
    assert!(
        events.contains(&device_problem("meter1", "exception: Illegal data address")),
        "{events:?}"
    );
    assert!(events.contains(&device_ok("meter2")), "{events:?}");
    assert!(!events
        .iter()
        .any(|e| matches!(e, StatusEvent::ConnectionDown { .. })));

    poller.abort();
}

#[tokio::test]
async fn non_finite_values_are_dropped_but_device_stays_ok() {
    let point = |name: &str, offset, data_type| PointConfig {
        name: name.to_string(),
        offset,
        data_type,
        scale: 1.0,
        absolute: false,
        unit: Some("V".to_string()),
        decimals: None,
        length: None,
    };
    let meter = DeviceConfig {
        id: "meter1".to_string(),
        unit_id: 1,
        blocks: vec![BlockConfig {
            function: Function::Holding,
            start: 0,
            count: 3,
            word_order: WordOrder::BigEndian,
            points: vec![
                point("float", 0, DataType::F32),
                point("raw", 2, DataType::U16),
            ],
        }],
    };
    let server = MockTcpServer::start().await;
    // 0x7FC0_7FC0 has an all-ones exponent and a nonzero mantissa: NaN.
    server.set_unit(1, UnitBehavior::Fixed(0x7FC0));
    assert!(f32::from_bits(0x7FC0_7FC0).is_nan());
    let (tx, mut rx) = mpsc::channel(64);
    let (status, mut status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(connection(&server, vec![meter]), tx, status));

    let readings = collect_for(&mut rx, Duration::from_millis(1500)).await;

    assert_eq!(
        readings.len(),
        2,
        "only 'raw' on each of two ticks: {readings:?}"
    );
    assert!(readings
        .iter()
        .all(|r| r.point_id.point == "raw" && r.value == 0x7FC0 as f64));
    let events = drain(&mut status_rx);
    assert!(events.contains(&device_ok("meter1")), "{events:?}");

    poller.abort();
}

#[tokio::test]
async fn string_point_is_read_as_text() {
    // The mock answers unit*1000 + address: 16706 = 0x4142 = "AB" and
    // 16707 = 0x4143 = "AC".
    assert_eq!(register_value(16, 0x03, 706), 0x4142);
    let firmware = PointConfig {
        name: "firmware".to_string(),
        offset: 0,
        data_type: DataType::String,
        scale: 1.0,
        absolute: false,
        unit: None,
        decimals: None,
        length: Some(2),
    };
    let device = DeviceConfig {
        id: "meter1".to_string(),
        unit_id: 16,
        blocks: vec![BlockConfig {
            function: Function::Holding,
            start: 706,
            count: 2,
            word_order: WordOrder::BigEndian,
            points: vec![firmware],
        }],
    };
    let server = MockTcpServer::start().await;
    let (tx, mut rx) = mpsc::channel(64);
    let (status, _status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(
        connection(&server, vec![device]),
        tx,
        status,
    ));

    let msgs = collect_msgs_for(&mut rx, Duration::from_millis(500)).await;
    let texts: Vec<_> = msgs
        .iter()
        .filter_map(|m| match m {
            PollerMsg::Text(t) => Some(t.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        texts,
        vec![TextReading {
            point_id: key_id("meter1", "firmware"),
            value: "ABAC".to_string(),
        }],
        "{msgs:?}"
    );
    assert!(
        msgs.iter().all(|m| !matches!(m, PollerMsg::Reading(_))),
        "no number reading for a string point: {msgs:?}"
    );

    poller.abort();
}

fn key_id(device: &str, point: &str) -> modbus_senml_gateway::types::PointId {
    modbus_senml_gateway::types::PointId {
        device: device.to_string(),
        point: point.to_string(),
    }
}

#[tokio::test]
async fn unanswered_request_times_out_and_skips_only_that_device() {
    let server = MockTcpServer::start().await;
    server.set_unit(1, UnitBehavior::Silent);
    let (tx, mut rx) = mpsc::channel(64);
    let (status, mut status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(
        connection(&server, vec![device("meter1", 1), device("meter2", 2)]),
        tx,
        status,
    ));

    let readings = collect_for(&mut rx, Duration::from_millis(1500)).await;

    assert!(
        readings.iter().all(|r| r.point_id.device == "meter2"),
        "got {readings:?}"
    );
    assert_eq!(
        readings.len(),
        4,
        "meter2's two points on each of two ticks"
    );
    assert_eq!(
        server.accepts().len(),
        1,
        "a timeout must not trigger a reconnect"
    );
    let events = drain(&mut status_rx);
    assert!(
        events.contains(&device_problem("meter1", "timeout")),
        "{events:?}"
    );
    assert!(events.contains(&device_ok("meter2")), "{events:?}");

    poller.abort();
}

#[tokio::test]
async fn socket_close_reconnects_with_capped_backoff_that_resets_after_success() {
    let server = MockTcpServer::start().await;
    server.set_mode(ServerMode::CloseOnRequest);
    let (tx, mut rx) = mpsc::channel(64);
    let (status, mut status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(
        connection(&server, vec![device("meter1", 1)]),
        tx,
        status,
    ));

    // Backoff min 1s, max 2s: reconnect gaps should run 1s, 2s, 2s.
    while server.accepts().len() < 4 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let accepts = server.accepts();
    let gaps: Vec<f64> = accepts
        .windows(2)
        .map(|w| (w[1] - w[0]).as_secs_f64())
        .collect();
    for (gap, expected) in gaps.iter().zip([1.0, 2.0, 2.0]) {
        assert!(
            (gap - expected).abs() < 0.3,
            "reconnect gaps {gaps:?}, expected ~[1, 2, 2]"
        );
    }

    // Let the server answer again: polling resumes on the next reconnect.
    server.set_mode(ServerMode::Normal);
    let reading = next_reading(&mut rx, Duration::from_secs(3))
        .await
        .expect("polling should resume after reconnect");
    assert_eq!(reading.point_id.device, "meter1");
    let events = drain(&mut status_rx);
    let down = StatusEvent::ConnectionDown {
        connection_id: "tcp-test".to_string(),
    };
    assert!(events.contains(&down), "{events:?}");

    // The successful read reset the backoff: the next drop reconnects after
    // ~1s (min), not the 2s cap it had reached.
    let closes_before = server.closes().len();
    let accepts_before = server.accepts().len();
    server.set_mode(ServerMode::CloseOnRequest);
    while server.accepts().len() <= accepts_before {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Index rather than `.last()`: the reconnected socket may already have
    // been closed again by the time this loop notices the accept.
    let close = server.closes()[closes_before];
    let accept = server.accepts()[accepts_before];
    let gap = (accept - close).as_secs_f64();
    assert!(
        (gap - 1.0).abs() < 0.3,
        "post-success reconnect gap {gap}, expected ~1s"
    );

    poller.abort();
}

#[tokio::test]
async fn connection_refused_is_retried() {
    // Grab a free port, then close it so connects are refused.
    let addr = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let mut cfg = ConnectionConfig {
        id: "refused".to_string(),
        transport: Transport::Tcp {
            host: addr.ip().to_string(),
            port: addr.port(),
        },
        poll_interval_secs: 1,
        io_timeout_ms: 200,
        reconnect_backoff_min_secs: 1,
        reconnect_backoff_max_secs: 1,
        devices: vec![device("meter1", 1)],
    };
    cfg.devices[0].blocks.truncate(1);
    let (tx, _rx) = mpsc::channel(64);
    let (status, mut status_rx) = status_channel();
    let poller = tokio::spawn(run_connection(cfg, tx, status));

    // Start listening on that port after the first failed attempt; the
    // poller must pick it up on a retry.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        drain(&mut status_rx),
        [StatusEvent::ConnectionDown {
            connection_id: "refused".to_string()
        }]
    );
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let (stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .expect("poller should retry the connect")
        .unwrap();
    drop(stream);

    poller.abort();
}
