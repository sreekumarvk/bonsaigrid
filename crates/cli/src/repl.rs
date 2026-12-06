use crate::client::{
    fetch_health, fetch_metrics, BonsaiClient, CliError, ClientConfigSpec, ClusterTopology,
    DecodedValue, HealthReport, SqlResult,
};
use serde_json::json;
use std::io::{BufRead, IsTerminal, Write};

pub fn print_get(val: Option<&DecodedValue>, json_mode: bool) {
    if json_mode {
        match val {
            Some(v) => println!("{}", v.to_json_value()),
            None => println!("null"),
        }
    } else {
        match val {
            Some(v) => println!("{}", v.display_text()),
            None => println!("(nil)"),
        }
    }
}

pub fn print_set(map: &str, key: &str, prev: Option<&DecodedValue>, json_mode: bool) {
    if json_mode {
        let prev_val = prev
            .map(DecodedValue::to_json_value)
            .unwrap_or(serde_json::Value::Null);
        println!(
            "{}",
            json!({
                "ok": true,
                "map": map,
                "key": key,
                "previous": prev_val,
            })
        );
    } else {
        println!("OK");
    }
}

pub fn print_del(map: &str, key: &str, prev: Option<&DecodedValue>, json_mode: bool) {
    if json_mode {
        let prev_val = prev
            .map(DecodedValue::to_json_value)
            .unwrap_or(serde_json::Value::Null);
        println!(
            "{}",
            json!({
                "deleted": prev.is_some(),
                "map": map,
                "key": key,
                "previous": prev_val,
            })
        );
    } else if prev.is_some() {
        println!("deleted");
    } else {
        println!("(nil)");
    }
}

pub fn print_sql_result(res: &SqlResult, json_mode: bool) {
    match res {
        SqlResult::Update { count } => {
            if json_mode {
                println!("{}", json!({ "updateCount": count }));
            } else {
                println!("OK ({count} rows affected)");
            }
        }
        SqlResult::Rows { columns, rows } => {
            if json_mode {
                let json_rows: Vec<Vec<serde_json::Value>> = rows
                    .iter()
                    .map(|r| {
                        r.iter()
                            .map(|cell| match cell {
                                Some(s) => serde_json::Value::String(s.clone()),
                                None => serde_json::Value::Null,
                            })
                            .collect()
                    })
                    .collect();
                println!(
                    "{}",
                    json!({
                        "columns": columns,
                        "rows": json_rows,
                    })
                );
                return;
            }
            if columns.is_empty() && rows.is_empty() {
                println!("(0 rows)");
                return;
            }
            let ncols = columns.len();
            let mut widths: Vec<usize> = columns.iter().map(|c| c.chars().count()).collect();
            for row in rows {
                for (i, cell) in row.iter().enumerate().take(ncols) {
                    let w = cell.as_deref().unwrap_or("NULL").chars().count();
                    if w > widths[i] {
                        widths[i] = w;
                    }
                }
            }
            let print_sep = |widths: &[usize]| {
                print!("+");
                for w in widths {
                    print!("{:-<1$}+", "", w + 2);
                }
                println!();
            };
            print_sep(&widths);
            print!("|");
            for (i, col) in columns.iter().enumerate() {
                print!(" {:<width$} |", col, width = widths[i]);
            }
            println!();
            print_sep(&widths);
            for row in rows {
                print!("|");
                for (i, width) in widths.iter().enumerate() {
                    let text = row.get(i).and_then(|c| c.as_deref()).unwrap_or("NULL");
                    print!(" {:<width$} |", text, width = *width);
                }
                println!();
            }
            print_sep(&widths);
            let noun = if rows.len() == 1 { "row" } else { "rows" };
            println!("({} {noun})", rows.len());
        }
    }
}

pub fn print_health(report: &HealthReport, json_mode: bool) {
    if json_mode {
        if let Ok(s) = serde_json::to_string(report) {
            println!("{s}");
        }
    } else {
        println!("nodeState: {}", report.node_state);
        println!("clusterState: {}", report.cluster_state);
        println!("clusterSafe: {}", report.cluster_safe);
        println!("clusterSize: {}", report.cluster_size);
        println!("migrationQueueSize: {}", report.migration_queue_size);
    }
}

pub fn print_members(topo: &ClusterTopology, json_mode: bool) {
    if json_mode {
        if let Ok(s) = serde_json::to_string(topo) {
            println!("{s}");
        }
        return;
    }
    println!(
        "Cluster {} (version {}, partitions {}, members {})",
        topo.cluster_id,
        topo.server_version,
        topo.partition_count,
        topo.members.len()
    );
    if !topo.tpc_ports.is_empty() {
        println!("TPC ports: {:?}", topo.tpc_ports);
    }
    for m in &topo.members {
        let marker = if m.uuid == topo.connected_member_uuid {
            "*"
        } else {
            " "
        };
        println!(
            "{marker} {}  {}:{}  v{}  lite={}",
            m.uuid, m.host, m.port, m.version, m.lite
        );
    }
}

pub fn print_metrics(raw: &str, json_mode: bool) {
    if json_mode {
        println!("{}", json!({ "metrics": raw }));
    } else {
        print!("{raw}");
        if !raw.ends_with('\n') {
            println!();
        }
    }
}

pub fn print_status(health: &HealthReport, topo: &ClusterTopology, json_mode: bool) {
    if json_mode {
        println!(
            "{}",
            json!({
                "health": health,
                "cluster": topo,
            })
        );
    } else {
        print_health(health, false);
        println!();
        print_members(topo, false);
    }
}

pub fn print_wan_status(val: &serde_json::Value, json_mode: bool) {
    if json_mode {
        println!("{val}");
        return;
    }
    let enabled = val["enabled"].as_bool().unwrap_or(false);
    println!("enabled: {enabled}");
    if !enabled {
        return;
    }
    println!("listenPort: {}", val["listenPort"]);
    println!(
        "mergePolicy: {}",
        val["mergePolicy"].as_str().unwrap_or("latest_update")
    );
    println!(
        "compression: {}  deltaEncoding: {}  initialSync: {}",
        val["compression"], val["deltaEncoding"], val["initialSync"]
    );
    println!(
        "queuedRecords: {}  queuedBytes: {}  shippedBatches: {}  errors: {}",
        val["queuedRecords"], val["queuedBytes"], val["shippedBatches"], val["errors"]
    );
    println!(
        "bytesRaw: {}  bytesCompressed: {}",
        val["bytesRaw"], val["bytesCompressed"]
    );
    if let Some(targets) = val["targets"].as_array() {
        if targets.is_empty() {
            println!("targets: (none)");
        } else {
            println!("targets:");
            for t in targets {
                println!(
                    "  - {}  paused={}  ackedSeq={}  lag={}",
                    t["target"].as_str().unwrap_or(""),
                    t["paused"],
                    t["ackedSeq"],
                    t["lag"]
                );
            }
        }
    }
}

pub fn print_wan_action(val: &serde_json::Value, json_mode: bool) {
    if json_mode {
        println!("{val}");
    } else {
        println!("OK {val}");
    }
}

fn print_repl_help() {
    println!("Commands:");
    println!("  <SQL>                     Execute a SQL query/statement");
    println!("  GET <map> <key>           Fetch an IMap entry");
    println!("  SET <map> <key> <value>   Put an IMap entry");
    println!("  DEL <map> <key>           Remove an IMap entry");
    println!("  \\health                   Check cluster health");
    println!("  \\members                  List cluster members");
    println!("  \\metrics                  Fetch Prometheus metrics");
    println!("  \\status                   Show combined health and members");
    println!("  \\h, help                  Show this help");
    println!("  \\q, exit, quit            Exit REPL");
}

fn next_token(input: &str) -> Option<(String, &str)> {
    let trimmed = input.trim_start();
    if trimmed.is_empty() {
        return None;
    }
    let mut chars = trimmed.char_indices();
    let first = chars.next()?.1;
    if first == '"' || first == '\'' {
        let quote = first;
        let mut out = String::new();
        let mut escaped = false;
        for (idx, ch) in chars {
            if escaped {
                match ch {
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    other => out.push(other),
                }
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == quote {
                let rest = &trimmed[idx + ch.len_utf8()..];
                return Some((out, rest));
            } else {
                out.push(ch);
            }
        }
        Some((out, ""))
    } else {
        let end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
        Some((trimmed[..end].to_string(), &trimmed[end..]))
    }
}

fn parse_set_rest(rest: &str) -> Option<(String, String, String)> {
    let (map, after_map) = next_token(rest)?;
    let (key, after_key) = next_token(after_map)?;
    let val_raw = after_key.trim();
    if val_raw.is_empty() {
        return None;
    }
    let val = if (val_raw.starts_with('"') && val_raw.ends_with('"'))
        || (val_raw.starts_with('\'') && val_raw.ends_with('\''))
    {
        next_token(val_raw)
            .filter(|(_, tail)| tail.trim().is_empty())
            .map(|(v, _)| v)
            .unwrap_or_else(|| val_raw.to_string())
    } else {
        val_raw.to_string()
    };
    Some((map, key, val))
}

pub fn run_repl(
    client: &mut BonsaiClient,
    spec: &ClientConfigSpec,
    json_mode: bool,
) -> Result<(), CliError> {
    let stdin = std::io::stdin();
    let is_tty = stdin.is_terminal();
    let mut reader = stdin.lock();
    let mut line = String::new();

    loop {
        if is_tty {
            print!("bonsai> ");
            let _ = std::io::stdout().flush();
        }
        line.clear();
        let n = reader
            .read_line(&mut line)
            .map_err(|e| CliError::conn(format!("stdin read failed: {e}")))?;
        if n == 0 {
            break;
        }
        let cmd = line.trim();
        if cmd.is_empty() || cmd.starts_with("--") {
            continue;
        }
        if cmd == "\\q" || cmd.eq_ignore_ascii_case("exit") || cmd.eq_ignore_ascii_case("quit") {
            break;
        }
        if cmd == "\\h" || cmd == "\\help" || cmd.eq_ignore_ascii_case("help") {
            print_repl_help();
            continue;
        }
        if cmd == "\\health" {
            match fetch_health(spec) {
                Ok(h) => print_health(&h, json_mode),
                Err(e) => eprintln!("Error: {e}"),
            }
            continue;
        }
        if cmd == "\\members" {
            print_members(client.topology(), json_mode);
            continue;
        }
        if cmd == "\\metrics" {
            match fetch_metrics(spec) {
                Ok(m) => print_metrics(&m, json_mode),
                Err(e) => eprintln!("Error: {e}"),
            }
            continue;
        }
        if cmd == "\\status" {
            match fetch_health(spec) {
                Ok(h) => print_status(&h, client.topology(), json_mode),
                Err(e) => eprintln!("Error: {e}"),
            }
            continue;
        }

        if let Some((verb, rest)) = next_token(cmd) {
            if verb.eq_ignore_ascii_case("GET") {
                if let Some((map, r1)) = next_token(rest) {
                    if let Some((key, r2)) = next_token(r1) {
                        if r2.trim().is_empty() {
                            match client.map_get(&map, &key) {
                                Ok(v) => print_get(v.as_ref(), json_mode),
                                Err(e) => eprintln!("Error: {e}"),
                            }
                            continue;
                        }
                    }
                }
                eprintln!("Usage: GET <map> <key>");
                continue;
            }
            if verb.eq_ignore_ascii_case("SET") {
                if let Some((map, key, val)) = parse_set_rest(rest) {
                    match client.map_set(&map, &key, &val, -1, false) {
                        Ok(prev) => print_set(&map, &key, prev.as_ref(), json_mode),
                        Err(e) => eprintln!("Error: {e}"),
                    }
                } else {
                    eprintln!("Usage: SET <map> <key> <value>");
                }
                continue;
            }
            if verb.eq_ignore_ascii_case("DEL") {
                if let Some((map, r1)) = next_token(rest) {
                    if let Some((key, r2)) = next_token(r1) {
                        if r2.trim().is_empty() {
                            match client.map_del(&map, &key) {
                                Ok(prev) => print_del(&map, &key, prev.as_ref(), json_mode),
                                Err(e) => eprintln!("Error: {e}"),
                            }
                            continue;
                        }
                    }
                }
                eprintln!("Usage: DEL <map> <key>");
                continue;
            }
        }

        match client.sql_execute(cmd) {
            Ok(res) => print_sql_result(&res, json_mode),
            Err(e) => eprintln!("Error: {e}"),
        }
    }

    Ok(())
}
