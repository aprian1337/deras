// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use super::options::{OPTIONS, env_name};
use super::*;

/// The layers of `code` alone, over the defaults and a server to talk to.
fn layers(code: impl FnOnce(&mut Config)) -> Layers {
    let mut layers = Layers::new();
    layers.code().servers = Some(vec!["localhost".into()]);
    code(layers.code());
    layers
}

fn problems(code: impl FnOnce(&mut Config)) -> Vec<String> {
    match layers(code).client() {
        Ok(_) => Vec::new(),
        Err(error) => error
            .problems
            .into_iter()
            .map(|p| format!("{} {}", p.option, p.message))
            .collect(),
    }
}

#[test]
fn the_defaults_are_valid_and_as_planned() {
    let layers = layers(|_| {});
    let client = layers.client().unwrap();
    assert_eq!(client.servers[0].to_string(), "localhost:7400");
    assert_eq!(client.request_timeout, Duration::from_secs(30));
    assert!(client.tracing);
    let producer = layers.producer().unwrap();
    assert_eq!(producer.acks, Acks::Quorum);
    assert!(producer.idempotence);
    assert_eq!(producer.linger, Duration::from_millis(5));
    assert_eq!(producer.compression, Compression::Lz4);
    assert_eq!(producer.max_in_flight_batches, 5);
    assert_eq!(producer.delivery_timeout, Duration::from_mins(2));
    assert_eq!(producer.on_buffer_full, OnBufferFull::Block);
    assert_eq!(producer.partitioner, Partitioner::KeyHash);
    let consumer = layers.consumer().unwrap();
    assert_eq!(consumer.max_in_flight_bytes, 16 * 1024 * 1024);
}

#[test]
fn presets_differ_from_the_defaults_and_lose_to_every_other_source() {
    let with = |preset| {
        layers(|c| c.producer.preset = Some(preset))
            .producer()
            .unwrap()
    };
    let low = with(Preset::LowLatency);
    assert_eq!(
        (low.linger, low.compression),
        (Duration::ZERO, Compression::None)
    );
    let high = with(Preset::HighThroughput);
    assert_eq!(high.linger, Duration::from_millis(20));
    assert_eq!(high.batch_max_bytes, 4 * 1024 * 1024);
    assert_eq!(high.buffer_max_bytes, 128 * 1024 * 1024);
    // No preset trades durability for speed.
    assert!(low.idempotence && high.idempotence);
    assert_eq!((low.acks, high.acks), (Acks::Quorum, Acks::Quorum));

    let mut layers = layers(|c| c.producer.preset = Some(Preset::LowLatency));
    layers.file(
        None,
        Config::from_toml("[producer]\nlinger_ms = 1").unwrap(),
    );
    assert_eq!(layers.producer().unwrap().linger, Duration::from_millis(1));
}

#[test]
fn later_sources_win_and_every_value_names_its_own() {
    let mut layers = Layers::new();
    layers.code().app_name = Some("in-code".into());
    layers.environment(
        Config::from_vars([
            ("DERAS_SERVERS", "a, b:1"),
            ("DERAS_APP_NAME", "in-env"),
            ("DERAS_PRODUCER_LINGER_MS", "2"),
            ("DERAS_PRODUCER_PRESET", "high_throughput"),
        ])
        .unwrap(),
    );
    let file = "app_name = \"in-file\"\n[producer]\nlinger_ms = 3\nbatch_max_records = 7";
    layers.file(Some("d.toml".into()), Config::from_toml(file).unwrap());
    layers.file(
        None,
        Config::from_toml("[producer]\nbatch_max_records = 8").unwrap(),
    );

    let effective = layers.effective();
    let shown = |name: &str| {
        let option = effective.get(name).unwrap();
        format!("{} from {}", option.value, option.source)
    };
    assert_eq!(shown("app_name"), "\"in-code\" from code");
    assert_eq!(shown("servers"), "[\"a\",\"b:1\"] from environment");
    assert_eq!(shown("producer.linger_ms"), "2 from environment");
    assert_eq!(shown("producer.batch_max_records"), "8 from file");
    assert_eq!(shown("producer.batch_max_bytes"), "4194304 from preset");
    assert_eq!(shown("producer.acks"), "\"quorum\" from default");
    assert!(
        effective
            .to_string()
            .contains("producer.acks = \"quorum\"  # default\n")
    );
    assert_eq!(layers.client().unwrap().servers.len(), 2);

    let mut layers = Layers::new();
    layers.file(
        Some("d.toml".into()),
        Config::from_toml("client_id = \"x\"").unwrap(),
    );
    let source = layers.effective().get("client_id").unwrap().source.clone();
    assert_eq!(source.to_string(), "file d.toml");
}

#[test]
fn every_option_reads_from_a_file_and_from_the_environment_alike() {
    for option in OPTIONS {
        let defaults = Config::defaults();
        // The options without a default hold text, or a list of it, or
        // follow from another.
        let value = (option.get)(&defaults).unwrap_or_else(|| match option.name {
            "servers" => "[\"a\"]".into(),
            "queue.max_in_flight" | "queue.batch_messages" => "7".into(),
            _ => "\"a\"".into(),
        });
        let toml = match option.name.split_once('.') {
            Some((section, name)) => format!("[{section}]\n{name} = {value}"),
            None => format!("{} = {value}", option.name),
        };
        let from_file = Config::from_toml(&toml).unwrap();
        let var = env_name(option.name);
        let text = value.trim_matches(['[', ']']).trim_matches('"');
        let from_env = Config::from_vars([(var, text)]).unwrap();
        assert_eq!(from_file, from_env, "{}", option.name);
        assert_eq!((option.get)(&from_env), Some(value), "{}", option.name);
    }
}

#[test]
fn options_that_do_not_go_together_name_the_fix() {
    assert_eq!(
        problems(|c| c.producer.acks = Some(Acks::None)),
        [
            "producer.acks is `none`, so the server never confirms a record and \
             `producer.idempotence` cannot work: set `producer.idempotence` to false, or \
             `producer.acks` to `leader` or `quorum`"
        ]
    );
    assert_eq!(
        problems(|c| c.producer.max_in_flight_batches = Some(6)),
        [
            "producer.max_in_flight_batches is 6, but the server recognizes only the last 5 \
             batches as retries: set it to at most 5, or `producer.idempotence` to false"
        ]
    );
    assert_eq!(
        problems(|c| {
            c.producer.idempotence = Some(false);
            c.producer.max_in_flight_batches = Some(6);
        }),
        [""; 0]
    );
    assert_eq!(
        problems(|c| {
            c.producer.batch_max_bytes = Some(4096);
            c.producer.buffer_max_bytes = Some(2048);
        }),
        [
            "producer.batch_max_bytes is 4096, over `producer.buffer_max_bytes`, which is 2048: \
             raise `producer.buffer_max_bytes` or lower `producer.batch_max_bytes`"
        ]
    );
}

#[test]
fn every_problem_is_reported_at_once_with_its_range() {
    let found = problems(|c| {
        c.servers = Some(vec!["http://x".into()]);
        c.connect_timeout_ms = Some(0);
        c.request_timeout_ms = Some(0);
        c.reconnect_backoff_min_ms = Some(9);
        c.reconnect_backoff_max_ms = Some(3);
        c.metadata_refresh_ms = Some(99);
        c.max_in_flight_total_bytes = Some(1);
        c.client_id = Some("x".repeat(256));
        c.producer.linger_ms = Some(60_001);
        c.producer.delivery_timeout_ms = Some(0);
        c.producer.batch_max_bytes = Some(1023);
        c.producer.buffer_max_bytes = Some(u64::MAX);
        c.producer.batch_max_records = Some(0);
        c.producer.max_in_flight_batches = Some(0);
        c.producer.max_block_ms = Some(u64::MAX);
        c.producer.retry_backoff_min_ms = Some(0);
        c.producer.retry_backoff_max_ms = Some(0);
        c.consumer.max_in_flight = Some(0);
        c.consumer.max_in_flight_bytes = Some(0);
    });
    let named: Vec<&str> = found.iter().filter_map(|p| p.split(' ').next()).collect();
    assert_eq!(
        named,
        [
            "servers",
            "connect_timeout_ms",
            "request_timeout_ms",
            "reconnect_backoff_min_ms",
            "metadata_refresh_ms",
            "max_in_flight_total_bytes",
            "client_id",
            "producer.linger_ms",
            "producer.delivery_timeout_ms",
            "producer.linger_ms",
            "producer.batch_max_bytes",
            "producer.buffer_max_bytes",
            "producer.batch_max_records",
            "producer.max_in_flight_batches",
            "producer.max_block_ms",
            "producer.retry_backoff_min_ms",
            "producer.retry_backoff_max_ms",
            "consumer.max_in_flight",
            "consumer.max_in_flight_bytes",
        ]
    );
    assert!(
        found[5].ends_with("is 1; set it from 1024 to 18446744073709551615"),
        "{}",
        found[5]
    );
}

#[test]
fn a_client_without_a_server_says_how_to_name_one() {
    let error = Layers::new().client().unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid configuration: `servers` names no server: set it, or give the client a URL such \
         as deras://localhost:7400"
    );
    let empty = layers(|c| c.servers = Some(Vec::new()))
        .client()
        .unwrap_err();
    assert!(empty.to_string().contains("is empty"), "{empty}");
}

#[test]
fn a_bad_file_or_variable_is_named() {
    let error = Config::from_toml("[producer]\nlingr = 1").unwrap_err();
    assert!(error.to_string().contains("lingr"), "{error}");
    let error = Config::from_file("/nowhere/deras.toml").unwrap_err();
    assert_eq!(error.problems[0].option, "/nowhere/deras.toml");

    let error = Config::from_vars([
        ("DERAS_PRODUCER_LINGER", "1"),
        ("DERAS_CONSUMER_X", "1"),
        ("DERAS_PRODUCER_ACKS", "most"),
        ("DERAS_REQUEST_TIMEOUT_MS", "-1"),
        // The server's own, and something else's.
        ("DERAS_DATA_DIR", "/var/lib/deras"),
        ("HOME", "/"),
    ])
    .unwrap_err();
    let named: Vec<_> = error.problems.iter().map(|p| p.option.as_str()).collect();
    assert_eq!(
        named,
        [
            "DERAS_PRODUCER_LINGER",
            "DERAS_CONSUMER_X",
            "DERAS_PRODUCER_ACKS",
            "DERAS_REQUEST_TIMEOUT_MS"
        ]
    );
    // Every problem is on the line, each with its option.
    let line = error.to_string();
    assert!(line.starts_with("invalid configuration: `DERAS_PRODUCER_LINGER` names"));
    assert_eq!(line.matches("; `DERAS_").count(), 3, "{line}");
    let message = &error.problems[2].message;
    assert!(message.starts_with("does not take `most`: "), "{message}");
    assert!(message.contains("quorum"), "{message}");
}

#[test]
fn a_configuration_written_out_reads_back_the_same() {
    let config = Config::from_toml("servers = [\"a\"]\n[consumer]\nmax_in_flight = 5").unwrap();
    let json = serde_json::to_string(&config).unwrap();
    assert_eq!(
        json,
        r#"{"servers":["a"],"producer":{},"consumer":{"max_in_flight":5},"queue":{}}"#
    );
    assert_eq!(serde_json::from_str::<Config>(&json).unwrap(), config);
}

#[test]
fn a_wait_shorter_than_a_millisecond_is_not_none() {
    assert_eq!(millis(Duration::from_nanos(1)), 1);
    assert_eq!(millis(Duration::from_millis(5)), 5);
    assert_eq!(millis(Duration::ZERO), 0);
    assert_eq!(millis(Duration::MAX), u64::MAX);
}

#[test]
fn sizes_print_in_the_largest_whole_unit() {
    for (bytes, text) in [
        (0, "0 bytes"),
        (1023, "1023 bytes"),
        (1024, "1 KiB"),
        (1536, "1536 bytes"),
        (3 << 10, "3 KiB"),
        (1 << 20, "1 MiB"),
        ((1 << 20) + 1024, "1025 KiB"),
        ((1 << 20) + 1, "1048577 bytes"),
    ] {
        assert_eq!(ByteSize::bytes(bytes).to_string(), text);
    }
    assert_eq!(ByteSize::mib(3), ByteSize::kib(3 * 1024));
    assert_eq!(ByteSize::mib(u64::MAX).as_u64(), u64::MAX);
}

/// The environment of a process cannot be changed safely while it runs, so
/// this test starts itself again with one of its own.
#[test]
fn the_environment_of_the_process_is_read() {
    const NAME: &str = "config::tests::the_environment_of_the_process_is_read";
    if std::env::var_os("DERAS_APP_NAME").is_some() {
        let config = Config::from_env().unwrap();
        assert_eq!(config.app_name.as_deref(), Some("from-parent"));
        return;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME])
        .env("DERAS_APP_NAME", "from-parent")
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());
}

#[cfg(unix)]
#[test]
fn a_variable_that_is_not_text_is_named_only_if_an_option_reads_it() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let bad = || OsString::from_vec(vec![b'a', 0xff]);
    let error = Config::from_os_vars([("DERAS_APP_NAME".into(), bad())]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid configuration: `DERAS_APP_NAME` is not valid UTF-8"
    );
    let others = [("DERAS_DATA_DIR".into(), bad()), ("PATH".into(), bad())];
    assert_eq!(Config::from_os_vars(others).unwrap(), Config::default());
}

#[test]
fn names_for_the_handshake_have_a_limit() {
    let with = |len| layers(|c| c.app_name = Some("x".repeat(len))).client();
    assert_eq!(with(255).unwrap().app_name.len(), 255);
    let error = with(256).unwrap_err().to_string();
    assert!(
        error.contains("`app_name` is longer than 255 bytes"),
        "{error}"
    );
}

#[test]
fn a_client_is_named_after_its_machine_and_program() {
    let settings = layers(|_| {}).client().unwrap();
    // The binary of these tests is called `deras-`, then a hash.
    assert!(
        settings.app_name.starts_with("deras-"),
        "{}",
        settings.app_name
    );
    if cfg!(target_os = "linux") && std::env::var_os("HOSTNAME").is_none() {
        let name = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap();
        assert_eq!(settings.client_id, name.trim());
        assert_ne!(settings.client_id, "");
    }
}

#[test]
fn the_options_of_a_queues_consumer_are_checked() {
    let queue = |code: fn(&mut Config)| layers(code).queue();
    let defaults = queue(|_| {}).unwrap();
    assert_eq!((defaults.concurrency, defaults.max_in_flight), (8, 16));
    assert_eq!(defaults.lock, Duration::from_secs(30));
    assert_eq!(defaults.auto_touch, Some(Duration::from_mins(15)));
    assert_eq!(defaults.shutdown_grace, Duration::from_secs(30));
    let settings = queue(|c| {
        c.queue.concurrency = Some(100_000);
        c.queue.auto_touch = Some(false);
        c.queue.shutdown_grace_ms = Some(0);
    });
    let settings = settings.unwrap();
    assert_eq!(settings.max_in_flight, 200_000, "twice as many");
    assert_eq!(settings.auto_touch, None);
    assert_eq!(settings.shutdown_grace, Duration::ZERO);
    let equal = queue(|c| {
        c.queue.concurrency = Some(3);
        c.queue.max_in_flight = Some(3);
        c.queue.auto_touch_max_ms = Some(30 * 86_400_000);
    });
    assert_eq!(equal.unwrap().max_in_flight, 3);

    // A consumer of batches holds two full ones for each handler.
    assert_eq!((defaults.batch, defaults.batch_bytes), (None, 4 << 20));
    assert_eq!(defaults.batch_wait, Duration::from_millis(10));
    let holds = |batch: u32, most: Option<u32>| {
        let mut layers = layers(|_| {});
        let code = &mut layers.code().queue;
        (code.batch_messages, code.max_in_flight) = (Some(batch), most);
        let settings = layers.queue().map_err(|error| error.to_string());
        settings.map(|settings| (settings.batch.unwrap(), settings.max_in_flight))
    };
    assert_eq!(holds(500, None), Ok((500, 8000)));
    assert_eq!(holds(100_000, None), Ok((100_000, 200_000)), "no more");
    assert_eq!(holds(50, Some(50)), Ok((50, 50)));
    let error = holds(51, Some(50)).unwrap_err();
    assert!(
        error.contains("is 50, under `queue.batch_messages`, which is 51"),
        "{error}"
    );

    let problems = |code| {
        let error = queue(code).unwrap_err();
        let shown = error.problems.into_iter();
        shown
            .map(|p| format!("{} {}", p.option, p.message))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        problems(|c| {
            c.queue.concurrency = Some(3);
            c.queue.max_in_flight = Some(2);
        }),
        [
            "queue.max_in_flight is 2, under `queue.concurrency`, which is 3, so some handlers \
             would never have work: raise the first or lower the second"
        ]
    );
    let found = problems(|c| {
        c.queue.concurrency = Some(0);
        c.queue.max_in_flight = Some(200_001);
        c.queue.max_in_flight_bytes = Some(0);
        c.queue.batch_messages = Some(0);
        c.queue.batch_bytes = Some(0);
        c.queue.batch_wait_ms = Some(86_400_001);
        c.queue.lock_ms = Some(0);
        c.queue.auto_touch_max_ms = Some(30 * 86_400_000 + 1);
        c.queue.shutdown_grace_ms = Some(86_400_001);
    });
    let named: Vec<&str> = found.iter().filter_map(|p| p.split(' ').next()).collect();
    assert_eq!(
        named,
        [
            "queue.concurrency",
            "queue.batch_messages",
            "queue.batch_bytes",
            "queue.batch_wait_ms",
            "queue.max_in_flight",
            "queue.max_in_flight_bytes",
            "queue.lock_ms",
            "queue.auto_touch_max_ms",
            "queue.shutdown_grace_ms",
        ]
    );
}
