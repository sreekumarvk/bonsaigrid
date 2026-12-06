mod client;
mod repl;

use clap::{Arg, ArgAction, ArgMatches, Command};
use client::{
    build_tls_config, fetch_health, fetch_metrics, generate_password_json, split_host_port,
    wan_add, wan_pause, wan_remove, wan_resume, wan_status, wan_sync, BonsaiClient, CliError,
    ClientConfigSpec, EXIT_OK, EXIT_SERVER,
};
use std::io::{BufRead, IsTerminal, Write};
use std::path::PathBuf;

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn parse_bool_env(key: &str) -> Result<Option<bool>, CliError> {
    let Some(raw) = env_non_empty(key) else {
        return Ok(None);
    };
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(Some(true)),
        "0" | "false" | "no" => Ok(Some(false)),
        _ => Err(CliError::usage(format!(
            "invalid boolean value {raw:?} for {key}: expected true/false or 1/0"
        ))),
    }
}

fn read_password_from_stdin() -> Result<String, CliError> {
    let stdin = std::io::stdin();
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .map_err(|e| CliError::usage(format!("failed to read password from stdin: {e}")))?;
    Ok(line.trim_end_matches(&['\r', '\n'][..]).to_string())
}

fn build_cli() -> Command {
    Command::new("bonsai-cli")
        .version(env!("CARGO_PKG_VERSION"))
        .about("Interactive CLI and operator tool for BonsaiGrid")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .arg(
            Arg::new("addr")
                .short('a')
                .long("addr")
                .value_name("HOST:PORT")
                .global(true)
                .help("Target BonsaiGrid host:port [env: BONSAI_ADDR, default: 127.0.0.1:5701]"),
        )
        .arg(
            Arg::new("cluster")
                .short('c')
                .long("cluster")
                .value_name("NAME")
                .global(true)
                .help("Cluster name [env: BONSAI_CLUSTER, default: dev]"),
        )
        .arg(
            Arg::new("user")
                .short('u')
                .long("user")
                .value_name("USER")
                .global(true)
                .help("Authentication username [env: BONSAI_USER]"),
        )
        .arg(
            Arg::new("password")
                .short('p')
                .long("password")
                .value_name("PASS")
                .global(true)
                .help("Authentication password [env: BONSAI_PASS]"),
        )
        .arg(
            Arg::new("password-stdin")
                .long("password-stdin")
                .action(ArgAction::SetTrue)
                .global(true)
                .help("Read password from stdin"),
        )
        .arg(
            Arg::new("admin-token")
                .long("admin-token")
                .value_name("TOKEN")
                .global(true)
                .help("HTTP admin Bearer token [env: BONSAI_ADMIN_TOKEN]"),
        )
        .arg(
            Arg::new("tls")
                .long("tls")
                .action(ArgAction::SetTrue)
                .global(true)
                .help("Enable TLS 1.3 [env: BONSAI_CLI_TLS]"),
        )
        .arg(
            Arg::new("tls-ca")
                .long("tls-ca")
                .value_name("PATH")
                .global(true)
                .help("CA certificate PEM file [env: BONSAI_TLS_CA]"),
        )
        .arg(
            Arg::new("tls-cert")
                .long("tls-cert")
                .value_name("PATH")
                .global(true)
                .help("Client certificate PEM file for mTLS [env: BONSAI_TLS_CERT]"),
        )
        .arg(
            Arg::new("tls-key")
                .long("tls-key")
                .value_name("PATH")
                .global(true)
                .help("Client private key PEM file for mTLS [env: BONSAI_TLS_KEY]"),
        )
        .arg(
            Arg::new("tls-server-name")
                .long("tls-server-name")
                .value_name("NAME")
                .global(true)
                .help("TLS SNI server name override (defaults to host in --addr)"),
        )
        .arg(
            Arg::new("timeout-ms")
                .long("timeout-ms")
                .value_name("MS")
                .global(true)
                .help("Connect and request timeout in milliseconds [default: 5000]"),
        )
        .arg(
            Arg::new("json")
                .long("json")
                .action(ArgAction::SetTrue)
                .global(true)
                .help("Emit JSON output"),
        )
        .subcommand(
            Command::new("sql")
                .about("Execute a one-shot SQL query or open interactive REPL if omitted")
                .arg(
                    Arg::new("query")
                        .value_name("QUERY")
                        .required(false)
                        .help("SQL statement to execute"),
                ),
        )
        .subcommand(Command::new("repl").about("Start interactive SQL/map REPL"))
        .subcommand(
            Command::new("get")
                .about("Get an IMap value by string key")
                .arg(Arg::new("map").value_name("MAP").required(true))
                .arg(Arg::new("key").value_name("KEY").required(true)),
        )
        .subcommand(
            Command::new("set")
                .about("Put an IMap string or JSON entry")
                .arg(Arg::new("map").value_name("MAP").required(true))
                .arg(Arg::new("key").value_name("KEY").required(true))
                .arg(Arg::new("value").value_name("VALUE").required(true))
                .arg(
                    Arg::new("ttl-ms")
                        .long("ttl-ms")
                        .value_name("MS")
                        .allow_hyphen_values(true)
                        .help("Entry TTL in milliseconds (-1 for infinite)"),
                )
                .arg(
                    Arg::new("raw-json")
                        .long("raw-json")
                        .action(ArgAction::SetTrue)
                        .help("Encode VALUE as HazelcastJsonValue (-130)"),
                ),
        )
        .subcommand(
            Command::new("del")
                .about("Remove an IMap entry by string key")
                .arg(Arg::new("map").value_name("MAP").required(true))
                .arg(Arg::new("key").value_name("KEY").required(true)),
        )
        .subcommand(Command::new("health").about("Check HTTP /hazelcast/health status"))
        .subcommand(Command::new("members").about("List cluster members via CP2"))
        .subcommand(Command::new("metrics").about("Fetch Prometheus /metrics"))
        .subcommand(Command::new("status").about("Combined health and member summary"))
        .subcommand(
            Command::new("wan")
                .about("Inspect and manage WAN replication topology and sync")
                .subcommand_required(true)
                .arg_required_else_help(true)
                .subcommand(Command::new("status").about("Show WAN replication runtime status"))
                .subcommand(
                    Command::new("add")
                        .about("Add a WAN replication target dynamically")
                        .arg(Arg::new("target").value_name("HOST:PORT").required(true))
                        .arg(
                            Arg::new("sync")
                                .long("sync")
                                .action(ArgAction::SetTrue)
                                .help("Trigger initial full-state bootstrap sync to the new target"),
                        ),
                )
                .subcommand(
                    Command::new("remove")
                        .about("Remove a WAN replication target dynamically")
                        .arg(Arg::new("target").value_name("HOST:PORT").required(true)),
                )
                .subcommand(
                    Command::new("pause")
                        .about("Pause WAN replication for one or all targets")
                        .arg(
                            Arg::new("target")
                                .long("target")
                                .value_name("HOST:PORT")
                                .help("Specific target host:port (pauses all targets if omitted)"),
                        ),
                )
                .subcommand(
                    Command::new("resume")
                        .about("Resume WAN replication for one or all targets")
                        .arg(
                            Arg::new("target")
                                .long("target")
                                .value_name("HOST:PORT")
                                .help("Specific target host:port (resumes all targets if omitted)"),
                        ),
                )
                .subcommand(
                    Command::new("sync")
                        .about("Trigger full-state WAN bootstrap sync")
                        .arg(
                            Arg::new("target")
                                .long("target")
                                .value_name("HOST:PORT")
                                .help("Specific target host:port (syncs all active targets if omitted)"),
                        )
                        .arg(
                            Arg::new("map")
                                .long("map")
                                .value_name("NAME")
                                .help("Sync only the named map (syncs all maps and aux structures if omitted)"),
                        ),
                ),
        )
        .subcommand(
            Command::new("hash-password")
                .about("Generate PBKDF2-HMAC-SHA256 credential JSON for BONSAI_SECURITY_CONFIG")
                .arg(
                    Arg::new("iterations")
                        .long("iterations")
                        .value_name("N")
                        .help("PBKDF2 iteration count (minimum 100000, default 600000)"),
                )
                .arg(
                    Arg::new("username")
                        .long("username")
                        .value_name("NAME")
                        .help("Wrap credential in a principal JSON object with this name"),
                )
                .arg(
                    Arg::new("admin")
                        .long("admin")
                        .action(ArgAction::SetTrue)
                        .help("Set admin=true on generated principal object"),
                ),
        )
}

fn resolve_client_spec(matches: &ArgMatches) -> Result<(ClientConfigSpec, bool), CliError> {
    let addr = matches
        .get_one::<String>("addr")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_ADDR"))
        .unwrap_or_else(|| "127.0.0.1:5701".to_string());
    split_host_port(&addr)?;

    let cluster = matches
        .get_one::<String>("cluster")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_CLUSTER"))
        .unwrap_or_else(|| "dev".to_string());
    if cluster.is_empty() {
        return Err(CliError::usage("--cluster must not be empty"));
    }

    let user = matches
        .get_one::<String>("user")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_USER"));

    let cli_pass = matches.get_one::<String>("password").cloned();
    let pass_stdin = matches.get_flag("password-stdin");
    if cli_pass.is_some() && pass_stdin {
        return Err(CliError::usage(
            "--password and --password-stdin cannot be used together",
        ));
    }
    let password = if let Some(p) = cli_pass {
        Some(p)
    } else if pass_stdin {
        Some(read_password_from_stdin()?)
    } else {
        env_non_empty("BONSAI_PASS")
    };

    let tls = if matches.get_flag("tls") {
        true
    } else {
        parse_bool_env("BONSAI_CLI_TLS")?.unwrap_or(false)
    };

    let tls_ca = matches
        .get_one::<String>("tls-ca")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_TLS_CA"))
        .map(PathBuf::from);
    let tls_cert = matches
        .get_one::<String>("tls-cert")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_TLS_CERT"))
        .map(PathBuf::from);
    let tls_key = matches
        .get_one::<String>("tls-key")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_TLS_KEY"))
        .map(PathBuf::from);
    let tls_server_name = matches
        .get_one::<String>("tls-server-name")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let timeout_ms = match matches.get_one::<String>("timeout-ms") {
        Some(raw) => {
            let v: u64 = raw.parse().map_err(|_| {
                CliError::usage(format!(
                    "invalid --timeout-ms {raw:?}: expected positive integer"
                ))
            })?;
            if v == 0 {
                return Err(CliError::usage("--timeout-ms must be >= 1"));
            }
            v
        }
        None => 5000,
    };

    let admin_token = matches
        .get_one::<String>("admin-token")
        .cloned()
        .or_else(|| env_non_empty("BONSAI_ADMIN_TOKEN"));

    let json = matches.get_flag("json");
    let spec = ClientConfigSpec {
        addr,
        cluster,
        user,
        password,
        admin_token,
        tls,
        tls_ca,
        tls_cert,
        tls_key,
        tls_server_name,
        timeout_ms,
    };
    let _ = build_tls_config(&spec)?;
    Ok((spec, json))
}

fn run_hash_password(global: &ArgMatches, sub: &ArgMatches) -> Result<i32, CliError> {
    let cli_pass = sub
        .get_one::<String>("password")
        .or_else(|| global.get_one::<String>("password"))
        .cloned();
    let pass_stdin = sub.get_flag("password-stdin") || global.get_flag("password-stdin");
    if cli_pass.is_some() && pass_stdin {
        return Err(CliError::usage(
            "--password and --password-stdin cannot be used together",
        ));
    }

    let password = if let Some(p) = cli_pass {
        p
    } else if pass_stdin {
        read_password_from_stdin()?
    } else if std::io::stdin().is_terminal() {
        eprint!("Password: ");
        let _ = std::io::stderr().flush();
        read_password_from_stdin()?
    } else {
        return Err(CliError::usage(
            "hash-password requires --password <PW> or --password-stdin",
        ));
    };

    let iterations = match sub.get_one::<String>("iterations") {
        Some(raw) => Some(raw.parse::<u32>().map_err(|_| {
            CliError::usage(format!(
                "invalid --iterations {raw:?}: expected positive integer"
            ))
        })?),
        None => None,
    };
    let username = sub.get_one::<String>("username").map(String::as_str);
    let admin = sub.get_flag("admin");
    if admin && username.is_none() {
        return Err(CliError::usage("--admin requires --username <NAME>"));
    }

    let out = generate_password_json(&password, iterations, username, admin)?;
    println!("{out}");
    Ok(EXIT_OK)
}

fn run() -> Result<i32, CliError> {
    let matches = match build_cli().try_get_matches() {
        Ok(m) => m,
        Err(e) => {
            use clap::error::ErrorKind;
            let code = match e.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => EXIT_OK,
                _ => client::EXIT_USAGE,
            };
            let _ = e.print();
            return Ok(code);
        }
    };

    let Some((sub_name, sub_matches)) = matches.subcommand() else {
        return Err(CliError::usage("a subcommand is required"));
    };

    if sub_name == "hash-password" {
        return run_hash_password(&matches, sub_matches);
    }

    let (spec, json_mode) = resolve_client_spec(&matches)?;

    match sub_name {
        "health" => {
            let report = fetch_health(&spec)?;
            repl::print_health(&report, json_mode);
            if report.is_healthy() {
                Ok(EXIT_OK)
            } else {
                Ok(EXIT_SERVER)
            }
        }
        "metrics" => {
            let raw = fetch_metrics(&spec)?;
            repl::print_metrics(&raw, json_mode);
            Ok(EXIT_OK)
        }
        "members" => {
            let client = BonsaiClient::connect(spec)?;
            repl::print_members(client.topology(), json_mode);
            Ok(EXIT_OK)
        }
        "status" => {
            let health = fetch_health(&spec)?;
            let client = BonsaiClient::connect(spec)?;
            repl::print_status(&health, client.topology(), json_mode);
            if health.is_healthy() {
                Ok(EXIT_OK)
            } else {
                Ok(EXIT_SERVER)
            }
        }
        "get" => {
            let map = sub_matches.get_one::<String>("map").unwrap();
            let key = sub_matches.get_one::<String>("key").unwrap();
            let mut client = BonsaiClient::connect(spec)?;
            let val = client.map_get(map, key)?;
            repl::print_get(val.as_ref(), json_mode);
            Ok(EXIT_OK)
        }
        "set" => {
            let map = sub_matches.get_one::<String>("map").unwrap();
            let key = sub_matches.get_one::<String>("key").unwrap();
            let value = sub_matches.get_one::<String>("value").unwrap();
            let raw_json = sub_matches.get_flag("raw-json");
            let ttl_ms = match sub_matches.get_one::<String>("ttl-ms") {
                Some(raw) => {
                    let v: i64 = raw.parse().map_err(|_| {
                        CliError::usage(format!("invalid --ttl-ms {raw:?}: expected integer"))
                    })?;
                    if v < -1 {
                        return Err(CliError::usage("--ttl-ms must be >= -1"));
                    }
                    v
                }
                None => -1,
            };
            if raw_json {
                client::encode_json_data(value)?;
            }
            let mut client = BonsaiClient::connect(spec)?;
            let prev = client.map_set(map, key, value, ttl_ms, raw_json)?;
            repl::print_set(map, key, prev.as_ref(), json_mode);
            Ok(EXIT_OK)
        }
        "del" => {
            let map = sub_matches.get_one::<String>("map").unwrap();
            let key = sub_matches.get_one::<String>("key").unwrap();
            let mut client = BonsaiClient::connect(spec)?;
            let prev = client.map_del(map, key)?;
            repl::print_del(map, key, prev.as_ref(), json_mode);
            Ok(EXIT_OK)
        }
        "sql" => {
            if let Some(query) = sub_matches.get_one::<String>("query") {
                let mut client = BonsaiClient::connect(spec)?;
                let res = client.sql_execute(query)?;
                repl::print_sql_result(&res, json_mode);
                Ok(EXIT_OK)
            } else {
                let mut client = BonsaiClient::connect(spec.clone())?;
                repl::run_repl(&mut client, &spec, json_mode)?;
                Ok(EXIT_OK)
            }
        }
        "repl" => {
            let mut client = BonsaiClient::connect(spec.clone())?;
            repl::run_repl(&mut client, &spec, json_mode)?;
            Ok(EXIT_OK)
        }
        "wan" => run_wan(&spec, sub_matches, json_mode),
        other => Err(CliError::usage(format!("unknown subcommand {other:?}"))),
    }
}

fn run_wan(
    spec: &ClientConfigSpec,
    wan_matches: &ArgMatches,
    json_mode: bool,
) -> Result<i32, CliError> {
    let Some((action, sub)) = wan_matches.subcommand() else {
        return Err(CliError::usage("wan subcommand required"));
    };
    match action {
        "status" => {
            let val = wan_status(spec)?;
            repl::print_wan_status(&val, json_mode);
            Ok(EXIT_OK)
        }
        "add" => {
            let target = sub.get_one::<String>("target").unwrap();
            split_host_port(target)?;
            let sync = sub.get_flag("sync");
            let val = wan_add(spec, target, sync)?;
            repl::print_wan_action(&val, json_mode);
            Ok(EXIT_OK)
        }
        "remove" => {
            let target = sub.get_one::<String>("target").unwrap();
            split_host_port(target)?;
            let val = wan_remove(spec, target)?;
            repl::print_wan_action(&val, json_mode);
            Ok(EXIT_OK)
        }
        "pause" => {
            let target = sub.get_one::<String>("target").map(String::as_str);
            if let Some(t) = target {
                split_host_port(t)?;
            }
            let val = wan_pause(spec, target)?;
            repl::print_wan_action(&val, json_mode);
            Ok(EXIT_OK)
        }
        "resume" => {
            let target = sub.get_one::<String>("target").map(String::as_str);
            if let Some(t) = target {
                split_host_port(t)?;
            }
            let val = wan_resume(spec, target)?;
            repl::print_wan_action(&val, json_mode);
            Ok(EXIT_OK)
        }
        "sync" => {
            let target = sub.get_one::<String>("target").map(String::as_str);
            if let Some(t) = target {
                split_host_port(t)?;
            }
            let map = sub.get_one::<String>("map").map(String::as_str);
            let val = wan_sync(spec, target, map)?;
            repl::print_wan_action(&val, json_mode);
            Ok(EXIT_OK)
        }
        other => Err(CliError::usage(format!("unknown wan subcommand {other:?}"))),
    }
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("error: {}", err.message);
            std::process::exit(err.code);
        }
    }
}
