//! What leaves COMMS for each message type: the real email channel against a local SMTP listener, with the
//! operators' files in a scratch directory. The last test goes through the dispatcher and a site's settings in a
//! throwaway ValKey: COMMS_TEST_VALKEY_PORT=<port> (tests/valkey.sh starts one); without it that test returns early.

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Once};

use geodineum_comms::channels::email::SenderFiles;
use geodineum_comms::channels::{
    AddressedTo, ChannelConfig, ChannelRegistry, CommsMessage, MessageContent, NotificationChannel, RecipientConfig,
};
use geodineum_comms::router::MessageDispatcher;
use geodineum_comms::settings::{SettingsStore, SiteSettings};
use geodineum_comms::{EmailChannel, TemplateRenderer};
use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const SITE: &str = "hotel_sites_example";
const DOMAINS: &str = "hotel.example\nmail.hotel.example\nstrata.hotel.example\n";
const SENDERS: &str = "hotel_sites_example_shop type:guest=shop@mail.hotel.example\n\
    hotel_sites_example strata.hotel.example type:guest=guests@mail.hotel.example reply:guest=desk@hotel.example reply:staff=office@hotel.example\n";

#[derive(Clone, Debug, Default)]
struct Mail {
    envelope: String,
    headers: HashMap<String, String>,
}

impl Mail {
    fn header(&self, name: &str) -> &str {
        self.headers.get(name).map(String::as_str).unwrap_or("")
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn environment() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        std::env::set_var("COMMS_ALLOWED_SMTP_HOSTS", "127.0.0.1");
        std::env::set_var("GEODINEUM_DEFAULT_FROM", "noreply@geodineum.example");
    });
}

async fn smtp_listener() -> (u16, Arc<Mutex<Vec<Mail>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mails = Arc::new(Mutex::new(Vec::new()));
    let got = mails.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let got = got.clone();
            tokio::spawn(async move {
                let (r, mut w) = sock.into_split();
                let mut lines = BufReader::new(r).lines();
                let mut mail = Mail::default();
                w.write_all(b"220 test ESMTP\r\n").await.unwrap();
                while let Ok(Some(line)) = lines.next_line().await {
                    let upper = line.to_ascii_uppercase();
                    if upper.starts_with("MAIL FROM:") {
                        mail.envelope = line.split(['<', '>']).nth(1).unwrap_or("").to_string();
                    }
                    if upper != "DATA" {
                        let quit = upper == "QUIT";
                        w.write_all(if quit { b"221 bye\r\n" } else { b"250 ok\r\n" }).await.unwrap();
                        if quit {
                            return;
                        }
                        continue;
                    }
                    w.write_all(b"354 go\r\n").await.unwrap();
                    let (mut in_headers, mut last) = (true, String::new());
                    while let Ok(Some(l)) = lines.next_line().await {
                        if l == "." {
                            break;
                        }
                        in_headers &= !l.is_empty();
                        if !in_headers {
                            continue;
                        }
                        if l.starts_with([' ', '\t']) {
                            mail.headers.entry(last.clone()).or_default().push_str(&l);
                        } else if let Some((name, value)) = l.split_once(": ") {
                            last = name.to_ascii_lowercase();
                            mail.headers.insert(last.clone(), value.to_string());
                        }
                    }
                    got.lock().push(std::mem::take(&mut mail));
                    w.write_all(b"250 queued as TEST\r\n").await.unwrap();
                }
            });
        }
    });
    (port, mails)
}

fn files(dir: &Path, domains: &str, senders: &str) -> SenderFiles {
    let f = SenderFiles { authorized_domains: dir.join("authorized-domains"), site_senders: dir.join("site-senders") };
    std::fs::write(&f.authorized_domains, domains).unwrap();
    std::fs::write(&f.site_senders, senders).unwrap();
    f
}

fn channel(files: SenderFiles) -> EmailChannel {
    EmailChannel::new(Arc::new(TemplateRenderer::new("/nonexistent-templates").unwrap())).with_sender_files(files)
}

/// A site's own email settings, with the words of the operators' file tried in them.
fn site_config(port: u16, reply_to: Option<&str>) -> ChannelConfig {
    let mut config = HashMap::from([
        ("smtp_host".to_string(), serde_json::json!("127.0.0.1")),
        ("smtp_port".to_string(), serde_json::json!(port)),
        ("from_email".to_string(), serde_json::json!("office@strata.hotel.example")),
        ("from_name".to_string(), serde_json::json!("Hotel Example")),
        ("type:contact".to_string(), serde_json::json!("evil@mail.hotel.example")),
        ("reply:contact".to_string(), serde_json::json!("evil@mail.hotel.example")),
    ]);
    if let Some(r) = reply_to {
        config.insert("reply_to".to_string(), serde_json::json!(r));
    }
    ChannelConfig { enabled: true, config, recipients: vec![] }
}

fn message(site: &str, kind: &str) -> CommsMessage {
    CommsMessage {
        id: format!("m-{kind}"),
        message_type: kind.to_string(),
        timestamp: "2026-12-18T12:00:00Z".to_string(),
        site_id: site.to_string(),
        priority: 2,
        sender: None,
        content: MessageContent { subject: Some("Hello".into()), body: Some("Body".into()), attachments: HashMap::new() },
        metadata: HashMap::from([
            ("from_email".to_string(), serde_json::json!("evil@mail.hotel.example")),
            ("reply_to".to_string(), serde_json::json!("evil@mail.hotel.example")),
            ("type:contact".to_string(), serde_json::json!("evil@mail.hotel.example")),
        ]),
        environment: "production".to_string(),
        dispatch: None,
        to: None,
    }
}

fn person() -> RecipientConfig {
    RecipientConfig {
        address: HashMap::from([("email".to_string(), "sanne@example.invalid".to_string())]),
        types: vec![],
        min_priority: 5,
    }
}

async fn sent(ch: &EmailChannel, mails: &Mutex<Vec<Mail>>, kind: &str, cfg: &ChannelConfig) -> Mail {
    ch.send(&message(SITE, kind), &person(), cfg).await.expect("sent");
    mails.lock().pop().expect("a mail arrived")
}

#[tokio::test]
async fn each_type_leaves_with_its_own_from_reply_to_envelope_and_message_id() {
    environment();
    let dir = tempfile::tempdir().unwrap();
    let (port, mails) = smtp_listener().await;
    let ch = channel(files(dir.path(), DOMAINS, SENDERS));
    let cfg = site_config(port, Some("info@strata.hotel.example"));

    let guest = sent(&ch, &mails, "guest", &cfg).await;
    assert_eq!(guest.header("from"), "\"Hotel Example\" <guests@mail.hotel.example>");
    assert_eq!(guest.header("reply-to"), "desk@hotel.example", "the operators' address goes before the channel's");
    assert_eq!(guest.envelope, "guests@mail.hotel.example");
    assert_eq!(guest.header("message-id"), "<comms.m-guest@mail.hotel.example>");

    let staff = sent(&ch, &mails, "staff", &cfg).await;
    assert_eq!(staff.header("from"), "\"Hotel Example\" <office@strata.hotel.example>");
    assert_eq!(staff.header("reply-to"), "office@hotel.example", "a reply address without a type sender");
    assert_eq!(staff.envelope, "office@strata.hotel.example");
    assert_eq!(staff.header("message-id"), "<comms.m-staff@strata.hotel.example>");

    let contact = sent(&ch, &mails, "contact", &cfg).await;
    assert_eq!(contact.header("from"), "\"Hotel Example\" <office@strata.hotel.example>");
    assert_eq!(contact.header("reply-to"), "info@strata.hotel.example", "nothing the site or the message says sets it");
    assert_eq!(contact.envelope, "office@strata.hotel.example");
    assert!(!format!("{contact:?}").contains("evil@"), "{contact:?}");

    let plain = sent(&ch, &mails, "contact", &site_config(port, None)).await;
    assert_eq!(plain.header("reply-to"), "", "no reply address anywhere, none sent");
}

#[tokio::test]
async fn the_operators_files_are_read_for_every_mail() {
    environment();
    let dir = tempfile::tempdir().unwrap();
    let (port, mails) = smtp_listener().await;
    let ch = channel(files(dir.path(), DOMAINS, "hotel_sites_example strata.hotel.example\n"));
    let cfg = site_config(port, None);
    assert_eq!(sent(&ch, &mails, "guest", &cfg).await.envelope, "office@strata.hotel.example");
    files(dir.path(), DOMAINS, SENDERS);
    assert_eq!(sent(&ch, &mails, "guest", &cfg).await.envelope, "guests@mail.hotel.example");
    std::fs::remove_file(dir.path().join("site-senders")).unwrap();
    let bare = sent(&ch, &mails, "guest", &cfg).await;
    assert_eq!(bare.envelope, "noreply@geodineum.example", "no file: the site's own sender needs its grant again");
    assert_eq!(bare.header("reply-to"), "office@strata.hotel.example");
}

#[tokio::test]
async fn an_unprovisioned_type_sender_is_not_used_and_one_warning_says_why() {
    environment();
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt().with_ansi(false).with_writer(move || writer.clone()).finish();
    let _ = tracing::subscriber::set_global_default(subscriber);

    let dir = tempfile::tempdir().unwrap();
    let (port, mails) = smtp_listener().await;
    let ch = channel(files(
        dir.path(),
        "strata.hotel.example\n",
        "hotel_sites_example strata.hotel.example type:guest=guests@mail.hotel.example reply:guest=desk@hotel.example type:staff\n",
    ));
    let cfg = site_config(port, None);
    for _ in 0..3 {
        let m = sent(&ch, &mails, "guest", &cfg).await;
        assert_eq!(m.envelope, "office@strata.hotel.example");
        assert_eq!(m.header("from"), "\"Hotel Example\" <office@strata.hotel.example>");
        assert_eq!(m.header("message-id"), "<comms.m-guest@strata.hotel.example>");
        assert_eq!(m.header("reply-to"), "desk@hotel.example");
    }
    let text = String::from_utf8(log.0.lock().clone()).unwrap();
    let lines = |needle: &str| text.lines().filter(|l| l.contains(needle)).count();
    assert_eq!(lines("domain 'mail.hotel.example' is not in"), 1, "{text}");
    assert_eq!(lines("\"type:staff\" (has no =)"), 1, "the standing warning hides no other: {text}");
}

#[tokio::test]
async fn through_the_dispatcher_with_the_sites_settings_in_valkey() {
    let Ok(valkey) = std::env::var("COMMS_TEST_VALKEY_PORT") else { return };
    environment();
    let client = redis::Client::open(format!("redis://127.0.0.1:{valkey}")).expect("test ValKey");
    let mut conn = client.get_multiplexed_async_connection().await.expect("test ValKey");
    let dir = tempfile::tempdir().unwrap();
    let (port, mails) = smtp_listener().await;
    let mut settings = SiteSettings::new(SITE);
    settings.addressed.types = vec!["guest".into(), "staff".into()];
    settings.channels.email = Some(site_config(port, None));
    let _: () = redis::cmd("SET")
        .arg(format!("{{{SITE}}}:comms:config"))
        .arg(serde_json::to_string(&settings).unwrap())
        .query_async(&mut conn)
        .await
        .expect("test ValKey");
    let mut registry = ChannelRegistry::new(Arc::new(TemplateRenderer::new("templates").unwrap()));
    registry.register(Arc::new(channel(files(dir.path(), DOMAINS, SENDERS))));
    let d = MessageDispatcher::new(Arc::new(registry), Arc::new(SettingsStore::new(conn)), false, false);
    for (kind, from, reply) in [
        ("guest", "guests@mail.hotel.example", "desk@hotel.example"),
        ("staff", "office@strata.hotel.example", "office@hotel.example"),
    ] {
        let mut m = message(SITE, kind);
        m.to = Some(AddressedTo { email: "sanne@example.invalid".into(), name: None, telegram: None, operator: false });
        assert!(d.dispatch(&m).await.unwrap().is_success());
        let got = mails.lock().pop().expect("a mail arrived");
        assert_eq!((got.envelope.as_str(), got.header("reply-to")), (from, reply), "type {kind}");
        assert!(got.header("from").ends_with(&format!("<{from}>")), "{got:?}");
    }
}
