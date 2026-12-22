// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Redis command dispatcher (execute_redis_command_with_state), extracted from redis.rs.

use super::*;
use crate::types::{Command, CommandResponse, ControlStateFamily, StringSetCondition};

pub fn execute_redis_command_with_state(
    args: Vec<Vec<u8>>,
    shard_id: ShardId,
    state: &mut RedisCommandState,
    mut execute: impl FnMut(Command) -> Result<CommandResponse, String>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::Error("ERR empty command".to_string());
    }
    let command = upper(&args[0]);
    match command.as_str() {
        "AUTH" if args.len() == 2 => {
            let configured = state
                .config
                .get("requirepass")
                .map(String::as_str)
                .unwrap_or_default();
            if configured.is_empty() || configured.as_bytes() == args[1].as_slice() {
                state.authenticated = true;
                RespValue::SimpleString("OK".to_string())
            } else {
                RespValue::Error("ERR invalid password".to_string())
            }
        }
        "PING" => RespValue::SimpleString(
            args.get(1)
                .map(|value| String::from_utf8_lossy(value).to_string())
                .unwrap_or_else(|| "PONG".to_string()),
        ),
        "ECHO" if args.len() == 2 => RespValue::Bulk(Some(args[1].clone())),
        "SELECT" if args.len() == 2 => match parse_u64(&args[1], "db") {
            Ok(0) => RespValue::SimpleString("OK".to_string()),
            Ok(_) => RespValue::Error("ERR DB index is out of range".to_string()),
            Err(err) => RespValue::Error(err),
        },
        "BGSAVE" if args.len() == 1 || args.len() == 2 => {
            RespValue::SimpleString("Background saving started".to_string())
        }
        "COMMAND" => redis_command_response(&args),
        "CONFIG" if args.len() >= 2 => redis_config_response(&args, state),
        "SLAVEOF" if args.len() == 3 => {
            let host = text_arg(&args[1]);
            let port = text_arg(&args[2]);
            if host.eq_ignore_ascii_case("no") && port.eq_ignore_ascii_case("one") {
                state.master = None;
            } else {
                state.master = Some((host, port));
            }
            RespValue::SimpleString("OK".to_string())
        }
        "INFO" if args.len() == 1 || args.len() == 2 => {
            let section = args
                .get(1)
                .map(|value| text_arg(value))
                .unwrap_or_else(|| "default".to_string());
            RespValue::Bulk(Some(
                redis_info(section.as_str(), shard_id, state).into_bytes(),
            ))
        }
        "PARTITION" if args.len() >= 2 => redis_partition_response(&args, shard_id, state),
        "PSLOTHASHKEY" if args.len() == 2 => {
            RespValue::Integer(bucket_id_for_key(String::from_utf8_lossy(&args[1]).as_ref()) as i64)
        }
        "PCLUSTERKEYSLOT" if args.len() == 2 => {
            RespValue::Integer(bucket_id_for_key(String::from_utf8_lossy(&args[1]).as_ref()) as i64)
        }
        "PCLUSTERHASH" if args.len() == 2 => {
            RespValue::Integer(stable_key_hash(String::from_utf8_lossy(&args[1]).as_ref()) as i64)
        }
        // Not `state.keyspace.len()`: the mirror holds names, and a name whose deadline has
        // passed is not a key. See `live_matching_keys`.
        "DBSIZE" if args.len() == 1 => {
            RespValue::Integer(live_matching_keys("*", state, &mut execute).len() as i64)
        }
        "TYPE" if args.len() == 2 => redis_type_response(&args[1], &mut execute),
        "GET" if args.len() == 2 => bytes_response(execute(Command::StringGet {
            key: name_arg(&args[1]),
        })),
        "MGET" if args.len() >= 2 => {
            let mut values = Vec::new();
            for key in args.iter().skip(1) {
                match execute(Command::StringGet {
                    key: name_arg(key),
                }) {
                    Ok(CommandResponse::Bytes { value }) => values.push(RespValue::Bulk(value)),
                    Ok(_) => return RespValue::Error("ERR invalid mget response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Array(values)
        }
        "GETDEL" if args.len() == 2 => {
            let key = name_arg(&args[1]);
            match execute(Command::StringGet { key: key.clone() }) {
                Ok(CommandResponse::Bytes { value }) => {
                    if value.is_some() {
                        if let Err(err) = execute(Command::CommonDelete { key }) {
                            return RespValue::Error(format!("ERR {err}"));
                        }
                        state.keyspace.remove(&name_arg(&args[1]));
                    }
                    RespValue::Bulk(value)
                }
                Ok(_) => RespValue::Error("ERR invalid getdel response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        // GETSET IS `SET key value GET`, AND CARRIES SET SEMANTICS WITH IT. The caller hands
        // over the whole new value, so the deadline that belonged to the value being replaced
        // goes with it. `StringSet` never touches the expiry index -- it drops an already-
        // lapsed record and then writes the block -- so it left the OLD countdown running under
        // the NEW value, and the key vanished at a time the caller had overwritten away. The
        // conditional write is the one that clears the deadline, and it carries the old value
        // back in the same command, so the separate `StringGet` that used to read it (and
        // could observe a different record than the one being replaced) is gone too.
        "GETSET" if args.len() == 3 => {
            let key = name_arg(&args[1]);
            match execute(Command::StringSetConditional {
                key: key.clone(),
                value: args[2].clone(),
                ttl_ms: None,
                condition: StringSetCondition::Always,
                return_old: true,
                keep_ttl: false,
            }) {
                Ok(CommandResponse::Bytes { value }) => {
                    state.keyspace.insert(key);
                    RespValue::Bulk(value)
                }
                Ok(_) => RespValue::Error("ERR invalid getset response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "SET" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let value = args[2].clone();
            let options = match parse_set_options(&args[3..]) {
                Ok(options) => options,
                Err(err) => return RespValue::Error(err),
            };
            // NOTE: the redis bridge rejects TTL+NX/XX ("not supported ... yet"), but that
            // is a stopgap limitation, not a semantic -- real Redis supports SET k v NX EX 10
            // and Rust deliberately does too (see the redis_string_hash_set_and_feature test).
            // We keep the more-capable Rust behavior rather than match a shim's TODO.
            match execute(Command::StringSetConditional {
                key: key.clone(),
                value,
                ttl_ms: options.ttl_ms,
                condition: options.condition,
                return_old: options.return_old,
                keep_ttl: options.keep_ttl,
            }) {
                Ok(CommandResponse::Bytes { value }) => {
                    if options.condition == StringSetCondition::Always || value.is_some() {
                        state.keyspace.insert(key);
                    }
                    RespValue::Bulk(value)
                }
                Ok(CommandResponse::Integer { value: 1 }) => {
                    state.keyspace.insert(key);
                    RespValue::SimpleString("OK".to_string())
                }
                Ok(CommandResponse::Integer { value: 0 }) => RespValue::Bulk(None),
                Ok(_) => RespValue::Error("ERR invalid set response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "SETNX" if args.len() == 3 => match execute(Command::StringSetConditional {
            key: name_arg(&args[1]),
            value: args[2].clone(),
            ttl_ms: None,
            condition: StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        }) {
            Ok(CommandResponse::Integer { value }) => {
                if value > 0 {
                    state.keyspace.insert(name_arg(&args[1]));
                }
                RespValue::Integer(value)
            }
            Ok(CommandResponse::Bytes { value: None }) => RespValue::Integer(0),
            Ok(_) => RespValue::Error("ERR invalid setnx response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        // MSET IS A BATCH OF SET, SO EACH PAIR CLEARS ITS OWN DEADLINE. Same rule, same
        // reason as GETSET above: the caller supplies the whole value for each key.
        "MSET" if args.len() >= 3 && args.len() % 2 == 1 => {
            for pair in args[1..].chunks(2) {
                if let Err(err) = execute(Command::StringSetConditional {
                    key: name_arg(&pair[0]),
                    value: pair[1].clone(),
                    ttl_ms: None,
                    condition: StringSetCondition::Always,
                    return_old: false,
                    keep_ttl: false,
                }) {
                    return RespValue::Error(format!("ERR {err}"));
                }
                state.keyspace.insert(name_arg(&pair[0]));
            }
            RespValue::SimpleString("OK".to_string())
        }
        "MSETNX" if args.len() >= 3 && args.len() % 2 == 1 => {
            for pair in args[1..].chunks(2) {
                match execute(Command::CommonExists {
                    key: name_arg(&pair[0]),
                }) {
                    Ok(CommandResponse::Integer { value }) if value > 0 => {
                        return RespValue::Integer(0);
                    }
                    Ok(CommandResponse::Integer { .. }) => {}
                    Ok(_) => return RespValue::Error("ERR invalid exists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            // The same write as MSET, though MSETNX can never observe the difference: it
            // only reaches here when NONE of its keys exist, and a key that does not exist
            // has no deadline to discard. It is spelled the same so a reader does not have
            // to re-derive that, and so the rule has one spelling rather than two.
            for pair in args[1..].chunks(2) {
                if let Err(err) = execute(Command::StringSetConditional {
                    key: name_arg(&pair[0]),
                    value: pair[1].clone(),
                    ttl_ms: None,
                    condition: StringSetCondition::Always,
                    return_old: false,
                    keep_ttl: false,
                }) {
                    return RespValue::Error(format!("ERR {err}"));
                }
                state.keyspace.insert(name_arg(&pair[0]));
            }
            RespValue::Integer(1)
        }
        "GETEX" if args.len() >= 2 => {
            let key = name_arg(&args[1]);
            match execute(Command::StringGet { key: key.clone() }) {
                Ok(CommandResponse::Bytes { value }) => {
                    if value.is_some() {
                        let deadline = match parse_getex_ttl_ms(&args[2..]) {
                            Ok(value) => value,
                            Err(err) => return RespValue::Error(err),
                        };
                        // PERSIST is its own outcome, and it is the one this used to lose:
                        // it shared a `None` with "no option words" and so cleared nothing.
                        match deadline {
                            GetExDeadline::Unchanged => {}
                            GetExDeadline::Persist => {
                                if let Err(err) = execute(Command::CommonPersist { key }) {
                                    return RespValue::Error(format!("ERR {err}"));
                                }
                            }
                            GetExDeadline::Arm(ttl_ms) => {
                                if let Err(err) = execute(Command::CommonExpire { key, ttl_ms }) {
                                    return RespValue::Error(format!("ERR {err}"));
                                }
                            }
                            // The value was already read above and is still returned; what
                            // the caller asked for is a key that is gone by the time they
                            // get it, so it goes now rather than in a millisecond.
                            GetExDeadline::Discard => {
                                if let Err(err) = execute(Command::CommonDelete { key: key.clone() })
                                {
                                    return RespValue::Error(format!("ERR {err}"));
                                }
                                state.keyspace.remove(&key);
                            }
                        }
                    }
                    RespValue::Bulk(value)
                }
                Ok(_) => RespValue::Error("ERR invalid getex response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "SETEX" if args.len() == 4 => match parse_u64(&args[2], "seconds") {
            // rejects a non-positive expiry ("invalid expire time"); Rust otherwise
            // stored a key with deadline now+0 that vanishes on the next access.
            Ok(0) => RespValue::Error("ERR invalid expire time in setex".to_string()),
            Ok(seconds) => match execute(Command::StringSetEx {
                key: name_arg(&args[1]),
                value: args[3].clone(),
                ttl_ms: seconds.saturating_mul(1000),
            }) {
                Ok(_) => {
                    state.keyspace.insert(name_arg(&args[1]));
                    RespValue::SimpleString("OK".to_string())
                }
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Err(err) => RespValue::Error(err),
        },
        "PSETEX" if args.len() == 4 => match parse_u64(&args[2], "milliseconds") {
            Ok(0) => RespValue::Error("ERR invalid expire time in psetex".to_string()),
            Ok(ttl_ms) => match execute(Command::StringSetEx {
                key: name_arg(&args[1]),
                value: args[3].clone(),
                ttl_ms,
            }) {
                Ok(_) => {
                    state.keyspace.insert(name_arg(&args[1]));
                    RespValue::SimpleString("OK".to_string())
                }
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Err(err) => RespValue::Error(err),
        },
        "EXISTS" if args.len() >= 2 => {
            let mut count = 0;
            for key in args.iter().skip(1) {
                match execute(Command::CommonExists {
                    key: name_arg(key),
                }) {
                    Ok(CommandResponse::Integer { value }) => count += value,
                    Ok(_) => return RespValue::Error("ERR invalid exists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(count)
        }
        "DEL" if args.len() >= 2 => {
            let mut removed = 0;
            for key_arg in args.iter().skip(1) {
                let key = name_arg(key_arg);
                match execute(Command::CommonExists { key: key.clone() }) {
                    Ok(CommandResponse::Integer { value }) => {
                        if value > 0 {
                            if let Err(err) = execute(Command::CommonDelete { key: key.clone() }) {
                                return RespValue::Error(format!("ERR {err}"));
                            }
                            state.keyspace.remove(&key);
                            removed += 1;
                        }
                    }
                    Ok(_) => return RespValue::Error("ERR invalid exists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(removed)
        }
        "UNLINK" if args.len() >= 2 => {
            let mut removed = 0;
            for key_arg in args.iter().skip(1) {
                let key = name_arg(key_arg);
                match execute(Command::CommonExists { key: key.clone() }) {
                    Ok(CommandResponse::Integer { value }) if value > 0 => {
                        if let Err(err) = execute(Command::CommonDelete { key: key.clone() }) {
                            return RespValue::Error(format!("ERR {err}"));
                        }
                        state.keyspace.remove(&key);
                        removed += 1;
                    }
                    Ok(CommandResponse::Integer { .. }) => {}
                    Ok(_) => return RespValue::Error("ERR invalid exists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(removed)
        }
        "TOUCH" if args.len() >= 2 => {
            let mut touched = 0;
            for key in args.iter().skip(1) {
                match execute(Command::CommonExists {
                    key: name_arg(key),
                }) {
                    Ok(CommandResponse::Integer { value }) => touched += value,
                    Ok(_) => return RespValue::Error("ERR invalid exists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(touched)
        }
        "RANDOMKEY" if args.len() == 1 => live_matching_keys("*", state, &mut execute)
            .into_iter()
            .next()
            .map(|key| RespValue::Bulk(Some(decode_or_raw(&key))))
            .unwrap_or(RespValue::Bulk(None)),
        "FLUSHDB" | "FLUSHALL" if args.len() == 1 || args.len() == 2 => {
            for key in state.keyspace.iter().cloned().collect::<Vec<_>>() {
                if let Err(err) = execute(Command::CommonDelete { key }) {
                    return RespValue::Error(format!("ERR {err}"));
                }
            }
            state.keyspace.clear();
            RespValue::SimpleString("OK".to_string())
        }
        "COPY" if args.len() == 3 || args.len() == 4 => {
            let replace = args
                .get(3)
                .is_some_and(|option| upper(option).as_str() == "REPLACE");
            copy_or_rename_key_response(&args[1], &args[2], false, replace, state, &mut execute)
        }
        "RENAME" if args.len() == 3 => {
            copy_or_rename_key_response(&args[1], &args[2], true, true, state, &mut execute)
        }
        "RENAMENX" if args.len() == 3 => {
            copy_or_rename_key_response(&args[1], &args[2], true, false, state, &mut execute)
        }
        "EXPIRE" if args.len() == 3 => expire_response(&args, 1000, state, &mut execute),
        "PEXPIRE" if args.len() == 3 => expire_response(&args, 1, state, &mut execute),
        "EXPIREAT" if args.len() == 3 => expire_at_response(&args, 1000, state, &mut execute),
        "PEXPIREAT" if args.len() == 3 => expire_at_response(&args, 1, state, &mut execute),
        "PERSIST" if args.len() == 2 => match execute(Command::CommonPersist {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
            Ok(_) => RespValue::Error("ERR invalid persist response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "EXPIRETIME" if args.len() == 2 => expire_time_response(&args[1], 1000, &mut execute),
        "PEXPIRETIME" if args.len() == 2 => expire_time_response(&args[1], 1, &mut execute),
        "TTL" if args.len() == 2 => match execute(Command::CommonTtl {
            key: name_arg(&args[1]),
        }) {
            // TTL: the negative sentinels (-2 missing, -1 no-expiry) pass through
            // unchanged; a positive remaining-ms value rounds UP to seconds ((ms+999)/1000).
            // The old `value / 1000` turned -1/-2 into 0 and floored sub-second remainders.
            Ok(CommandResponse::Integer { value }) => {
                if value < 0 {
                    RespValue::Integer(value)
                } else {
                    RespValue::Integer((value + 999) / 1000)
                }
            }
            Ok(_) => RespValue::Error("ERR invalid ttl response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "PTTL" if args.len() == 2 => integer_response(execute(Command::CommonTtl {
            key: name_arg(&args[1]),
        })),
        "STRLEN" if args.len() == 2 => integer_response(execute(Command::StringLen {
            key: name_arg(&args[1]),
        })),
        "GETRANGE" if args.len() == 4 => string_getrange_response(&args, &mut execute),
        "SETRANGE" if args.len() == 4 => {
            let response = string_setrange_response(&args, &mut execute);
            if matches!(response, RespValue::Integer(_)) {
                state.keyspace.insert(name_arg(&args[1]));
            }
            response
        }
        "APPEND" if args.len() == 3 => {
            // ONE COMMAND: the shard appends while it holds the key, so two clients appending to
            // one string cannot both read the old value and drop each other's bytes.
            let key = name_arg(&args[1]);
            match execute(Command::StringAppend {
                key: key.clone(),
                value: args[2].clone(),
            }) {
                Ok(CommandResponse::Integer { value }) => {
                    state.keyspace.insert(key);
                    RespValue::Integer(value)
                }
                Ok(_) => RespValue::Error("ERR invalid append response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "INCR" if args.len() == 2 => {
            let response = string_increment_response(&args[1], 1, &mut execute);
            if matches!(response, RespValue::Integer(_)) {
                state.keyspace.insert(name_arg(&args[1]));
            }
            response
        }
        "DECR" if args.len() == 2 => {
            let response = string_increment_response(&args[1], -1, &mut execute);
            if matches!(response, RespValue::Integer(_)) {
                state.keyspace.insert(name_arg(&args[1]));
            }
            response
        }
        "INCRBY" if args.len() == 3 => match parse_i64_arg(&args[2], "increment") {
            Ok(increment) => {
                let response = string_increment_response(&args[1], increment, &mut execute);
                if matches!(response, RespValue::Integer(_)) {
                    state.keyspace.insert(name_arg(&args[1]));
                }
                response
            }
            Err(err) => RespValue::Error(err),
        },
        "INCRBYFLOAT" if args.len() == 3 => {
            let response = string_increment_float_response(&args[1], &args[2], &mut execute);
            if matches!(response, RespValue::Bulk(Some(_))) {
                state.keyspace.insert(name_arg(&args[1]));
            }
            response
        }
        "DECRBY" if args.len() == 3 => match parse_i64_arg(&args[2], "decrement") {
            // rejects DECRBY i64::MIN ("decrement would overflow"): negating it
            // overflows i64. Plain `-decrement` panics in debug and wraps to i64::MIN in
            // release (then silently stores a wrong value). Guard with checked_neg.
            Ok(decrement) => match decrement.checked_neg() {
                Some(neg) => {
                    let response = string_increment_response(&args[1], neg, &mut execute);
                    if matches!(response, RespValue::Integer(_)) {
                        state.keyspace.insert(name_arg(&args[1]));
                    }
                    response
                }
                None => RespValue::Error("ERR decrement would overflow".to_string()),
            },
            Err(err) => RespValue::Error(err),
        },
        "HINCRBYFLOAT" if args.len() == 4 => {
            let response =
                hash_increment_float_response(&args[1], &args[2], &args[3], &mut execute);
            if matches!(response, RespValue::Bulk(Some(_))) {
                state.keyspace.insert(name_arg(&args[1]));
            }
            response
        }
        "HSET" if args.len() >= 4 && args.len() % 2 == 0 => {
            let key = name_arg(&args[1]);
            let mut added = 0;
            for pair in args[2..].chunks(2) {
                let field = name_arg(&pair[0]);
                // Whether the field is there is a question the field map answers; the value is not
                // wanted, so no block is read for it.
                match execute(Command::HashFieldExists {
                    key: key.clone(),
                    field,
                }) {
                    Ok(CommandResponse::Integer { value: 0 }) => added += 1,
                    Ok(CommandResponse::Integer { value: 1 }) => {}
                    Ok(_) => return RespValue::Error("ERR invalid hexists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            let entries = args[2..]
                .chunks(2)
                .map(|pair| (name_arg(&pair[0]), pair[1].clone()))
                .collect();
            match execute(Command::HashMultiSet {
                key: key.clone(),
                entries,
            }) {
                Ok(_) => {
                    state.keyspace.insert(key);
                    RespValue::Integer(added)
                }
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "HSETNX" if args.len() == 4 => match execute(Command::HashFieldExists {
            key: name_arg(&args[1]),
            field: name_arg(&args[2]),
        }) {
            Ok(CommandResponse::Integer { value: 1 }) => RespValue::Integer(0),
            Ok(CommandResponse::Integer { value: 0 }) => match execute(Command::HashSet {
                key: name_arg(&args[1]),
                field: name_arg(&args[2]),
                value: args[3].clone(),
            }) {
                Ok(_) => {
                    state.keyspace.insert(name_arg(&args[1]));
                    RespValue::Integer(1)
                }
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Ok(_) => RespValue::Error("ERR invalid hget response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "HMSET" if args.len() >= 4 && args.len() % 2 == 0 => {
            let entries = args[2..]
                .chunks(2)
                .map(|pair| (name_arg(&pair[0]), pair[1].clone()))
                .collect();
            match execute(Command::HashMultiSet {
                key: name_arg(&args[1]),
                entries,
            }) {
                Ok(_) => {
                    state.keyspace.insert(name_arg(&args[1]));
                    RespValue::SimpleString("OK".to_string())
                }
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "HGET" if args.len() == 3 => bytes_response(execute(Command::HashGet {
            key: name_arg(&args[1]),
            field: name_arg(&args[2]),
        })),
        "HSTRLEN" if args.len() == 3 => match execute(Command::HashGet {
            key: name_arg(&args[1]),
            field: name_arg(&args[2]),
        }) {
            Ok(CommandResponse::Bytes { value }) => {
                RespValue::Integer(value.map(|value| value.len() as i64).unwrap_or_default())
            }
            Ok(_) => RespValue::Error("ERR invalid hstrlen response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "HEXISTS" if args.len() == 3 => integer_response(execute(Command::HashFieldExists {
            key: name_arg(&args[1]),
            field: name_arg(&args[2]),
        })),
        "HMGET" if args.len() >= 3 => {
            match execute(Command::HashMultiGet {
                key: name_arg(&args[1]),
                fields: args.iter().skip(2).map(|field| name_arg(field)).collect(),
            }) {
                Ok(CommandResponse::Values { values }) => {
                    RespValue::Array(values.into_iter().map(RespValue::Bulk).collect())
                }
                Ok(_) => RespValue::Error("ERR invalid hmget response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "HINCRBY" if args.len() == 4 => match parse_i64_arg(&args[3], "increment") {
            Ok(increment) => integer_response(execute(Command::HashIncrBy {
                key: name_arg(&args[1]),
                field: name_arg(&args[2]),
                increment,
            })),
            Err(err) => RespValue::Error(err),
        },
        "HGETALL" if args.len() == 2 => match execute(Command::HashGetAll {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::HashEntries { entries }) => RespValue::Array(
                entries
                    .into_iter()
                    .flat_map(|(field, value)| {
                        vec![
                            RespValue::Bulk(Some(decode_or_raw(&field))),
                            RespValue::Bulk(Some(value)),
                        ]
                    })
                    .collect(),
            ),
            Ok(_) => RespValue::Error("ERR invalid hgetall response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "HKEYS" if args.len() == 2 => match execute(Command::HashGetAll {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::HashEntries { entries }) => RespValue::Array(
                entries
                    .into_iter()
                    .map(|(field, _)| RespValue::Bulk(Some(decode_or_raw(&field))))
                    .collect(),
            ),
            Ok(_) => RespValue::Error("ERR invalid hkeys response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "HVALS" if args.len() == 2 => match execute(Command::HashGetAll {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::HashEntries { entries }) => RespValue::Array(
                entries
                    .into_iter()
                    .map(|(_, value)| RespValue::Bulk(Some(value)))
                    .collect(),
            ),
            Ok(_) => RespValue::Error("ERR invalid hvals response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "HSCAN" if args.len() >= 3 => {
            let cursor = match parse_usize(&args[2], "cursor") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let (pattern, count) = match parse_scan_tail_options(&args[3..]) {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            match execute(Command::HashGetAll {
                key: name_arg(&args[1]),
            }) {
                Ok(CommandResponse::HashEntries { mut entries }) => {
                    entries.sort_by(|left, right| left.0.cmp(&right.0));
                    let values = entries
                        .into_iter()
                        .filter(|(field, _)| redis_pattern_matches_bytes(pattern.as_bytes(), &decode_or_raw(field)))
                        .flat_map(|(field, value)| {
                            [
                                RespValue::Bulk(Some(decode_or_raw(&field))),
                                RespValue::Bulk(Some(value)),
                            ]
                        })
                        .collect();
                    redis_cursor_block_response(cursor, count, values)
                }
                Ok(_) => RespValue::Error("ERR invalid hscan response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "HLEN" if args.len() == 2 => integer_response(execute(Command::HashLen {
            key: name_arg(&args[1]),
        })),
        "HDEL" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let mut removed = 0;
            for field in args.iter().skip(2) {
                let field = name_arg(field);
                // Presence is the field map's to say, so the value is not read to count a removal.
                match execute(Command::HashFieldExists {
                    key: key.clone(),
                    field: field.clone(),
                }) {
                    Ok(CommandResponse::Integer { value: 1 }) => {
                        if let Err(err) = execute(Command::HashDelete {
                            key: key.clone(),
                            field,
                        }) {
                            return RespValue::Error(format!("ERR {err}"));
                        }
                        removed += 1;
                    }
                    Ok(CommandResponse::Integer { value: 0 }) => {}
                    Ok(_) => return RespValue::Error("ERR invalid hexists response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(removed)
        }
        "ZADD" if args.len() >= 4 && args.len() % 2 == 0 => {
            let key = name_arg(&args[1]);
            let mut pairs = Vec::new();
            for chunk in args[2..].chunks(2) {
                match parse_score_arg(&chunk[0]) {
                    Ok((score, false, false)) => pairs.push((score, chunk[1].clone())),
                    Ok(_) => {
                        return RespValue::Error(
                            "ERR min and max cannot be exclusive here".to_string(),
                        )
                    }
                    Err(err) => return RespValue::Error(err),
                }
            }
            // One command per run of members, each added in order, so the answer counts what
            // the same number of single adds would. A command takes a bounded number of members,
            // so a longer call is several.
            let mut added = 0;
            for run in pairs.chunks(crate::types::MAX_ZSET_MEMBERS_PER_COMMAND) {
                let members = run
                    .iter()
                    .map(|(score, member)| crate::types::ZSetScoredMember {
                        member: member.clone(),
                        score: *score,
                    })
                    .collect();
                match execute(Command::ZSetAddMany { key: key.clone(), members }) {
                    Ok(CommandResponse::Integer { value }) => added += value,
                    Ok(_) => return RespValue::Error("ERR invalid zadd response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            state.keyspace.insert(key);
            RespValue::Integer(added)
        }
        "ZSCORE" if args.len() == 3 => match execute(Command::ZSetScore {
            key: name_arg(&args[1]),
            member: args[2].clone(),
        }) {
            Ok(CommandResponse::Bytes { value }) => RespValue::Bulk(value),
            Ok(_) => RespValue::Error("ERR invalid zscore response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "ZREM" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let mut removed = 0;
            for members in args[2..].chunks(crate::types::MAX_ZSET_MEMBERS_PER_COMMAND) {
                match execute(Command::ZSetRemoveMany {
                    key: key.clone(),
                    members: members.to_vec(),
                }) {
                    Ok(CommandResponse::Integer { value }) => removed += value,
                    Ok(_) => return RespValue::Error("ERR invalid zrem response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(removed)
        }
        "ZCARD" if args.len() == 2 => match execute(Command::ZSetCard {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
            Ok(_) => RespValue::Error("ERR invalid zcard response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "ZRANGE" | "ZREVRANGE" if args.len() == 4 || args.len() == 5 || args.len() == 6 => {
            let mut rev = command == "ZREVRANGE";
            let mut withscores = false;
            for flag in args.iter().skip(4) {
                match text_arg(flag).to_ascii_uppercase().as_str() {
                    "WITHSCORES" => withscores = true,
                    "REV" if command == "ZRANGE" => rev = true,
                    other => {
                        return RespValue::Error(format!("ERR syntax error near {other}"))
                    }
                }
            }
            match (
                parse_i64_arg(&args[2], "start"),
                parse_i64_arg(&args[3], "stop"),
            ) {
                (Ok(start), Ok(stop)) => match execute(Command::ZSetRange {
                    key: name_arg(&args[1]),
                    start,
                    stop,
                    rev,
                }) {
                    Ok(CommandResponse::Members { members }) => {
                        interleaved_members_response(members, withscores)
                    }
                    Ok(_) => RespValue::Error("ERR invalid zrange response".to_string()),
                    Err(err) => RespValue::Error(format!("ERR {err}")),
                },
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "ZRANGEBYSCORE" | "ZREVRANGEBYSCORE" if args.len() >= 4 => {
            let rev = command == "ZREVRANGEBYSCORE";
            let mut withscores = false;
            // LIMIT offset count: a negative count means "to the end"; a negative offset
            // selects nothing (Redis semantics).
            let mut limit: Option<(i64, i64)> = None;
            let mut idx = 4;
            while idx < args.len() {
                match name_arg(&args[idx]).to_ascii_uppercase().as_str() {
                    "WITHSCORES" => {
                        withscores = true;
                        idx += 1;
                    }
                    "LIMIT" if idx + 2 < args.len() => {
                        match (
                            parse_i64_arg(&args[idx + 1], "offset"),
                            parse_i64_arg(&args[idx + 2], "count"),
                        ) {
                            (Ok(offset), Ok(count)) => limit = Some((offset, count)),
                            (Err(err), _) | (_, Err(err)) => return RespValue::Error(err),
                        }
                        idx += 3;
                    }
                    other => {
                        return RespValue::Error(format!("ERR syntax error near {other}"))
                    }
                }
            }
            // ZREVRANGEBYSCORE takes (max, min); the engine always takes (min, max).
            let (low_raw, high_raw) = if rev {
                (&args[3], &args[2])
            } else {
                (&args[2], &args[3])
            };
            match (parse_score_arg(low_raw), parse_score_arg(high_raw)) {
                (Ok((min, min_exclusive, _)), Ok((max, max_exclusive, _))) => {
                    match execute(Command::ZSetRangeByScore {
                        key: name_arg(&args[1]),
                        min,
                        max,
                        min_exclusive,
                        max_exclusive,
                        rev,
                    }) {
                        Ok(CommandResponse::Members { members }) => {
                            interleaved_members_response(
                                limit_member_pairs(members, limit),
                                withscores,
                            )
                        }
                        Ok(_) => {
                            RespValue::Error("ERR invalid zrangebyscore response".to_string())
                        }
                        Err(err) => RespValue::Error(format!("ERR {err}")),
                    }
                }
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "ZREMRANGEBYSCORE" if args.len() == 4 => {
            match (parse_score_arg(&args[2]), parse_score_arg(&args[3])) {
                (Ok((min, min_exclusive, _)), Ok((max, max_exclusive, _))) => {
                    let key = name_arg(&args[1]);
                    match execute(Command::ZSetRangeByScore {
                        key: key.clone(),
                        min,
                        max,
                        min_exclusive,
                        max_exclusive,
                        rev: false,
                    }) {
                        Ok(CommandResponse::Members { members }) => {
                            remove_zset_members(&key, members, &mut execute)
                        }
                        Ok(_) => RespValue::Error(
                            "ERR invalid zremrangebyscore response".to_string(),
                        ),
                        Err(err) => RespValue::Error(format!("ERR {err}")),
                    }
                }
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "ZREMRANGEBYRANK" if args.len() == 4 => {
            match (
                parse_i64_arg(&args[2], "start"),
                parse_i64_arg(&args[3], "stop"),
            ) {
                (Ok(start), Ok(stop)) => {
                    let key = name_arg(&args[1]);
                    match execute(Command::ZSetRange {
                        key: key.clone(),
                        start,
                        stop,
                        rev: false,
                    }) {
                        Ok(CommandResponse::Members { members }) => {
                            remove_zset_members(&key, members, &mut execute)
                        }
                        Ok(_) => RespValue::Error(
                            "ERR invalid zremrangebyrank response".to_string(),
                        ),
                        Err(err) => RespValue::Error(format!("ERR {err}")),
                    }
                }
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "ZMSCORE" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let mut scores = Vec::with_capacity(args.len() - 2);
            for member in args.iter().skip(2) {
                match execute(Command::ZSetScore {
                    key: key.clone(),
                    member: member.clone(),
                }) {
                    Ok(CommandResponse::Bytes { value }) => scores.push(RespValue::Bulk(value)),
                    Ok(_) => return RespValue::Error("ERR invalid zmscore response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Array(scores)
        }
        "QUIT" => {
            state.closing = true;
            RespValue::SimpleString("OK".to_string())
        }
        "CLIENT" if args.len() >= 2 => match name_arg(&args[1]).to_ascii_uppercase().as_str() {
            "SETNAME" if args.len() == 3 => {
                if args[2].iter().any(|b| *b <= b' ' || *b > b'~') {
                    RespValue::Error(
                        "ERR Client names cannot contain spaces, newlines or special characters."
                            .to_string(),
                    )
                } else {
                    state.client_name = args[2].clone();
                    RespValue::SimpleString("OK".to_string())
                }
            }
            "GETNAME" if args.len() == 2 => {
                if state.client_name.is_empty() {
                    RespValue::Bulk(None)
                } else {
                    RespValue::Bulk(Some(state.client_name.clone()))
                }
            }
            "ID" if args.len() == 2 => RespValue::Integer(state.client_id as i64),
            "SETINFO" if args.len() == 4 => {
                match name_arg(&args[2]).to_ascii_uppercase().as_str() {
                    "LIB-NAME" | "LIB-VER" => RespValue::SimpleString("OK".to_string()),
                    other => RespValue::Error(format!("ERR Unrecognized option '{other}'")),
                }
            }
            _ => RespValue::Error(
                "ERR unknown subcommand or wrong number of arguments for 'CLIENT'".to_string(),
            ),
        },
        "ZINCRBY" if args.len() == 4 => match parse_score_arg(&args[2]) {
            Ok((increment, false, _)) => match execute(Command::ZSetIncrBy {
                key: name_arg(&args[1]),
                member: args[3].clone(),
                increment,
            }) {
                Ok(CommandResponse::Bytes { value }) => RespValue::Bulk(value),
                Ok(_) => RespValue::Error("ERR invalid zincrby response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Ok(_) => RespValue::Error("ERR increment cannot be exclusive".to_string()),
            Err(err) => RespValue::Error(err),
        },
        "ZCOUNT" if args.len() == 4 => {
            match (parse_score_arg(&args[2]), parse_score_arg(&args[3])) {
                (Ok((min, min_exclusive, _)), Ok((max, max_exclusive, _))) => {
                    match execute(Command::ZSetRangeByScore {
                        key: name_arg(&args[1]),
                        min,
                        max,
                        min_exclusive,
                        max_exclusive,
                        rev: false,
                    }) {
                        Ok(CommandResponse::Members { members }) => {
                            RespValue::Integer((members.len() / 2) as i64)
                        }
                        Ok(_) => RespValue::Error("ERR invalid zcount response".to_string()),
                        Err(err) => RespValue::Error(format!("ERR {err}")),
                    }
                }
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "ZPOPMIN" | "ZPOPMAX" if args.len() == 2 || args.len() == 3 => {
            let count = match args.get(2) {
                None => 1,
                Some(raw) => match parse_i64_arg(raw, "count") {
                    Ok(count) if count >= 0 => count as u64,
                    Ok(_) => {
                        return RespValue::Error(
                            "ERR value is out of range, must be positive".to_string(),
                        )
                    }
                    Err(err) => return RespValue::Error(err),
                },
            };
            match execute(Command::ZSetPop {
                key: name_arg(&args[1]),
                min: command == "ZPOPMIN",
                count,
            }) {
                Ok(CommandResponse::Members { members }) => RespValue::Array(
                    members
                        .into_iter()
                        .map(|value| RespValue::Bulk(Some(value)))
                        .collect(),
                ),
                Ok(_) => RespValue::Error("ERR invalid zpop response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "ZRANK" | "ZREVRANK" if args.len() == 3 => match execute(Command::ZSetRank {
            key: name_arg(&args[1]),
            member: args[2].clone(),
            rev: command == "ZREVRANK",
        }) {
            Ok(CommandResponse::Bytes { value: Some(rank) }) => {
                match String::from_utf8_lossy(&rank).parse::<i64>() {
                    Ok(rank) => RespValue::Integer(rank),
                    Err(_) => RespValue::Error("ERR invalid zrank response".to_string()),
                }
            }
            Ok(CommandResponse::Bytes { value: None }) => RespValue::Bulk(None),
            Ok(_) => RespValue::Error("ERR invalid zrank response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "LPUSH" | "RPUSH" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let left = command == "LPUSH";
            // One command per run of elements, each pushed in order, so the list ends as the same
            // number of single pushes leaves it. A command takes a bounded number of elements, so
            // a longer call is several.
            let mut length = 0;
            for members in args[2..].chunks(crate::types::MAX_LIST_ELEMENTS_PER_COMMAND) {
                match execute(Command::ListPushMany {
                    key: key.clone(),
                    members: members.to_vec(),
                    left,
                }) {
                    Ok(CommandResponse::Integer { value }) => length = value,
                    Ok(_) => return RespValue::Error("ERR invalid lpush response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            state.keyspace.insert(key);
            RespValue::Integer(length)
        }
        "LPOP" | "RPOP" if args.len() == 2 || args.len() == 3 => {
            let key = name_arg(&args[1]);
            let left = command == "LPOP";
            // Optional COUNT arg: answers an array (possibly empty) instead of a bulk/nil.
            let count = if args.len() == 3 {
                match parse_i64_arg(&args[2], "count") {
                    Ok(count) if count >= 0 => Some(count),
                    Ok(_) => return RespValue::Error("ERR value is out of range, must be positive".to_string()),
                    Err(err) => return RespValue::Error(err),
                }
            } else {
                None
            };
            // One command per run of elements, so a count of many is a few commands rather than one
            // per element. A run that comes back short means the list is empty.
            let mut popped: Vec<Vec<u8>> = Vec::new();
            let mut remaining = usize::try_from(count.unwrap_or(1)).unwrap_or(usize::MAX);
            while remaining > 0 {
                let take = remaining.min(crate::types::MAX_LIST_ELEMENTS_PER_COMMAND);
                match execute(Command::ListPopMany {
                    key: key.clone(),
                    left,
                    count: take,
                }) {
                    Ok(CommandResponse::Members { members }) => {
                        let short = members.len() < take;
                        popped.extend(members);
                        if short {
                            break;
                        }
                    }
                    Ok(_) => return RespValue::Error("ERR invalid lpop response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
                remaining -= take;
            }
            match count {
                None => match popped.pop() {
                    Some(value) => RespValue::Bulk(Some(value)),
                    None => RespValue::Bulk(None),
                },
                Some(_) if popped.is_empty() => RespValue::Bulk(None),
                Some(_) => RespValue::Array(
                    popped
                        .into_iter()
                        .map(|value| RespValue::Bulk(Some(value)))
                        .collect(),
                ),
            }
        }
        "LRANGE" if args.len() == 4 => {
            match (
                parse_i64_arg(&args[2], "start"),
                parse_i64_arg(&args[3], "stop"),
            ) {
                (Ok(start), Ok(stop)) => match execute(Command::ListRange {
                    key: name_arg(&args[1]),
                    start,
                    stop,
                }) {
                    Ok(CommandResponse::Members { members }) => RespValue::Array(
                        members
                            .into_iter()
                            .map(|member| RespValue::Bulk(Some(member)))
                            .collect(),
                    ),
                    Ok(_) => return RespValue::Error("ERR invalid lrange response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                },
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "LINDEX" if args.len() == 3 => match parse_i64_arg(&args[2], "index") {
            // One element is a one-element range: LRANGE already resolves a negative index
            // from the tail and answers empty when it falls outside the list.
            Ok(index) => match execute(Command::ListRange {
                key: name_arg(&args[1]),
                start: index,
                stop: index,
            }) {
                Ok(CommandResponse::Members { mut members }) => {
                    RespValue::Bulk(if members.is_empty() { None } else { Some(members.remove(0)) })
                }
                Ok(_) => RespValue::Error("ERR invalid lindex response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Err(err) => RespValue::Error(err),
        },
        "LPUSHX" | "RPUSHX" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let left = command == "LPUSHX";
            // Push only onto a list that already exists; otherwise answer 0 and write nothing.
            match execute(Command::ListLen { key: key.clone() }) {
                Ok(CommandResponse::Integer { value }) if value > 0 => {}
                Ok(CommandResponse::Integer { .. }) => return RespValue::Integer(0),
                Ok(_) => return RespValue::Error("ERR invalid llen response".to_string()),
                Err(err) => return RespValue::Error(format!("ERR {err}")),
            }
            let mut length = 0;
            for member in args.iter().skip(2) {
                match execute(Command::ListPush {
                    key: key.clone(),
                    member: member.clone(),
                    left,
                }) {
                    Ok(CommandResponse::Integer { value }) => length = value,
                    Ok(_) => return RespValue::Error("ERR invalid lpushx response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(length)
        }
        "LSET" if args.len() == 4 => match parse_i64_arg(&args[2], "index") {
            Ok(index) => match execute(Command::ListSet {
                key: name_arg(&args[1]),
                index,
                member: args[3].clone(),
            }) {
                Ok(CommandResponse::Integer { value: 1 }) => RespValue::SimpleString("OK".to_string()),
                Ok(CommandResponse::Integer { .. }) => {
                    RespValue::Error("ERR index out of range".to_string())
                }
                Ok(_) => RespValue::Error("ERR invalid lset response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Err(err) => RespValue::Error(err),
        },
        "LREM" if args.len() == 4 => match parse_i64_arg(&args[2], "count") {
            Ok(count) => match execute(Command::ListRemove {
                key: name_arg(&args[1]),
                count,
                member: args[3].clone(),
            }) {
                Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
                Ok(_) => RespValue::Error("ERR invalid lrem response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Err(err) => RespValue::Error(err),
        },
        "LTRIM" if args.len() == 4 => {
            match (
                parse_i64_arg(&args[2], "start"),
                parse_i64_arg(&args[3], "stop"),
            ) {
                (Ok(start), Ok(stop)) => match execute(Command::ListTrim {
                    key: name_arg(&args[1]),
                    start,
                    stop,
                }) {
                    Ok(CommandResponse::Integer { .. }) => RespValue::SimpleString("OK".to_string()),
                    Ok(_) => RespValue::Error("ERR invalid ltrim response".to_string()),
                    Err(err) => RespValue::Error(format!("ERR {err}")),
                },
                (Err(err), _) | (_, Err(err)) => RespValue::Error(err),
            }
        }
        "LLEN" if args.len() == 2 => match execute(Command::ListLen {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
            Ok(_) => RespValue::Error("ERR invalid llen response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "SADD" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            // One command per run of members, each member asked about and added in order, so a
            // member named twice in one call counts once. A command takes a bounded number of
            // members, so a longer call is several.
            let mut added = 0;
            for members in args[2..].chunks(crate::types::MAX_SET_MEMBERS_PER_COMMAND) {
                match execute(Command::SetAddMany {
                    key: key.clone(),
                    members: members.to_vec(),
                }) {
                    Ok(CommandResponse::Integer { value }) => added += value,
                    Ok(_) => return RespValue::Error("ERR invalid sadd response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            if added > 0 {
                state.keyspace.insert(key);
            }
            RespValue::Integer(added)
        }
        "SMEMBERS" if args.len() == 2 => match execute(Command::SetMembers {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::Members { members }) => RespValue::Array(
                members
                    .into_iter()
                    .map(|member| RespValue::Bulk(Some(member)))
                    .collect(),
            ),
            Ok(_) => RespValue::Error("ERR invalid smembers response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "SCARD" if args.len() == 2 => match execute(Command::SetCard {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
            Ok(_) => RespValue::Error("ERR invalid scard response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "SISMEMBER" if args.len() == 3 => match execute(Command::SetIsMember {
            key: name_arg(&args[1]),
            member: args[2].clone(),
        }) {
            Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
            Ok(_) => RespValue::Error("ERR invalid sismember response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "SMISMEMBER" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let mut answers = Vec::with_capacity(args.len() - 2);
            for member in args.iter().skip(2) {
                match execute(Command::SetIsMember {
                    key: key.clone(),
                    member: member.clone(),
                }) {
                    Ok(CommandResponse::Integer { value }) => {
                        answers.push(RespValue::Integer(value));
                    }
                    Ok(_) => {
                        return RespValue::Error("ERR invalid sismember response".to_string());
                    }
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Array(answers)
        }
        "SREM" if args.len() >= 3 => {
            let key = name_arg(&args[1]);
            let mut removed = 0;
            for members in args[2..].chunks(crate::types::MAX_SET_MEMBERS_PER_COMMAND) {
                match execute(Command::SetRemoveMany {
                    key: key.clone(),
                    members: members.to_vec(),
                }) {
                    Ok(CommandResponse::Integer { value }) => removed += value,
                    Ok(_) => return RespValue::Error("ERR invalid srem response".to_string()),
                    Err(err) => return RespValue::Error(format!("ERR {err}")),
                }
            }
            RespValue::Integer(removed)
        }
        "SPOP" if args.len() == 2 || args.len() == 3 => {
            let key = name_arg(&args[1]);
            let count = match args.get(2) {
                Some(value) => match parse_usize(value, "count") {
                    Ok(value) => Some(value),
                    Err(err) => return RespValue::Error(err),
                },
                None => None,
            };
            let selected = match first_set_members(&key, count.unwrap_or(1), &mut execute) {
                Ok(members) => members,
                Err(err) => return RespValue::Error(err),
            };
            for member in &selected {
                if let Err(err) = execute(Command::SetRemove {
                    key: key.clone(),
                    member: member.clone(),
                }) {
                    return RespValue::Error(format!("ERR {err}"));
                }
            }
            match count {
                Some(_) => RespValue::Array(
                    selected
                        .into_iter()
                        .map(|member| RespValue::Bulk(Some(member)))
                        .collect(),
                ),
                None => RespValue::Bulk(selected.into_iter().next()),
            }
        }
        "SRANDMEMBER" if args.len() == 2 || args.len() == 3 => {
            let count = match args.get(2) {
                Some(value) => match parse_i64_arg(value, "count") {
                    Ok(value) => Some(value),
                    Err(err) => return RespValue::Error(err),
                },
                None => None,
            };
            // ONLY AS MANY MEMBERS AS THE ANSWER CAN NAME, in byte order. A negative count
            // repeats members, but never needs more distinct ones than it asks for, and cycling
            // the first `take` of them gives what cycling the whole set gave: index < take.
            let wanted = match count {
                Some(count) if count >= 0 => count as usize,
                Some(count) => count.checked_neg().map(|n| n as usize).unwrap_or(0),
                None => 1,
            };
            match first_set_members(&name_arg(&args[1]), wanted, &mut execute) {
                Ok(members) => match count {
                    Some(count) if count >= 0 => RespValue::Array(
                        members
                            .into_iter()
                            .map(|member| RespValue::Bulk(Some(member)))
                            .collect(),
                    ),
                    Some(_) => {
                        // Negative count = |count| members WITH repetition. computes
                        // n = -count; for i64::MIN that overflows to a negative n so the
                        // fill loop runs zero times. unsigned_abs() would instead yield
                        // 2^63 here and attempt an unbounded allocation (hang / OOM DoS).
                        let mut out = Vec::new();
                        for index in 0..wanted {
                            if members.is_empty() {
                                break;
                            }
                            out.push(RespValue::Bulk(Some(
                                members[index % members.len()].clone(),
                            )));
                        }
                        RespValue::Array(out)
                    }
                    None => RespValue::Bulk(members.into_iter().next()),
                },
                Err(err) => RespValue::Error(err),
            }
        }
        "SSCAN" if args.len() >= 3 => {
            let cursor = match parse_usize(&args[2], "cursor") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let (pattern, count) = match parse_scan_tail_options(&args[3..]) {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            match sorted_set_members(&name_arg(&args[1]), &mut execute) {
                Ok(members) => redis_cursor_block_response(
                    cursor,
                    count,
                    members
                        .into_iter()
                        .filter(|member| redis_pattern_matches_bytes(pattern.as_bytes(), member))
                        .map(|member| RespValue::Bulk(Some(member)))
                        .collect(),
                ),
                Err(err) => RespValue::Error(err),
            }
        }
        "SMOVE" if args.len() == 4 => {
            let source = name_arg(&args[1]);
            let destination = name_arg(&args[2]);
            let member = args[3].clone();
            match set_has_member(&source, &member, &mut execute) {
                Ok(true) => {
                    if let Err(err) = execute(Command::SetRemove {
                        key: source,
                        member: member.clone(),
                    }) {
                        return RespValue::Error(format!("ERR {err}"));
                    }
                    if let Err(err) = execute(Command::SetAdd {
                        key: destination.clone(),
                        member,
                    }) {
                        return RespValue::Error(format!("ERR {err}"));
                    }
                    state.keyspace.insert(destination);
                    RespValue::Integer(1)
                }
                Ok(false) => RespValue::Integer(0),
                Err(err) => RespValue::Error(err),
            }
        }
        "SDIFF" if args.len() >= 2 => {
            set_algebra_response(&args[1..], SetAlgebraOp::Diff, &mut execute)
        }
        "SINTER" if args.len() >= 2 => {
            set_algebra_response(&args[1..], SetAlgebraOp::Inter, &mut execute)
        }
        "SUNION" if args.len() >= 2 => {
            set_algebra_response(&args[1..], SetAlgebraOp::Union, &mut execute)
        }
        "KEYS" if args.len() == 2 => redis_keys_response(&args[1], state, &mut execute),
        "SCAN" if args.len() >= 2 => redis_scan_response(&args, state, &mut execute),
        "FAPPEND" if args.len() == 4 => match parse_u64(&args[2], "timestamp_ms") {
            Ok(timestamp_ms) => status_ok(execute(Command::FeatureAppend {
                key: name_arg(&args[1]),
                points: vec![FeaturePoint {
                    timestamp_ms,
                    value: args[3].clone(),
                }],
            })),
            Err(err) => RespValue::Error(err),
        },
        "FAPPENDPOLICY" if args.len() == 5 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let policy = match parse_feature_write_policy(&args[4]) {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let result = execute(Command::FeatureAppendWithPolicy {
                key: name_arg(&args[1]),
                points: vec![FeaturePoint {
                    timestamp_ms,
                    value: args[3].clone(),
                }],
                policy,
                // The text protocol has no way to name a token: a request through it is the
                // request every client sent before tokens existed.
                retry_token: None,
            });
            // A merge-reduce append answers with what landed rather than a changed/unchanged flag:
            // [samples written, cells created, cells merged].
            match result {
                Ok(CommandResponse::CellMergeReceipt {
                    samples_written,
                    cells_created,
                    cells_merged,
                    ..
                }) => RespValue::Array(vec![
                    RespValue::Integer(samples_written as i64),
                    RespValue::Integer(cells_created as i64),
                    RespValue::Integer(cells_merged as i64),
                ]),
                other => integer_response(other),
            }
        }
        "FQUERY" if args.len() == 4 || args.len() == 5 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let count = match args.get(4) {
                Some(value) => match parse_usize(value, "count") {
                    Ok(value) => Some(value),
                    Err(err) => return RespValue::Error(err),
                },
                None => None,
            };
            match execute(Command::FeatureQuery {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                count,
            }) {
                Ok(CommandResponse::FeaturePoints { points }) => RespValue::Array(
                    points
                        .into_iter()
                        .map(|point| {
                            RespValue::Array(vec![
                                RespValue::Integer(point.timestamp_ms as i64),
                                RespValue::Bulk(Some(point.value)),
                            ])
                        })
                        .collect(),
                ),
                Ok(_) => RespValue::Error("ERR invalid fquery response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "FQUERYFILTER" if args.len() == 8 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let count = match parse_usize(&args[4], "count") {
                Ok(value) => Some(value),
                Err(err) => return RespValue::Error(err),
            };
            let op = match parse_feature_filter_op(&text_arg(&args[6])) {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            match execute(Command::FeatureQueryFiltered {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                count,
                filters: vec![FeatureFilter {
                    field: name_arg(&args[5]),
                    op,
                    value: match parse_u64(&args[7], "filter_value") {
                        Ok(value) => value,
                        Err(err) => return RespValue::Error(err),
                    },
                }],
            }) {
                Ok(CommandResponse::FeaturePoints { points }) => RespValue::Array(
                    points
                        .into_iter()
                        .map(|point| {
                            RespValue::Array(vec![
                                RespValue::Integer(point.timestamp_ms as i64),
                                RespValue::Bulk(Some(point.value)),
                            ])
                        })
                        .collect(),
                ),
                Ok(_) => RespValue::Error("ERR invalid fqueryfilter response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "FQUERYFILTERSTR" if args.len() >= 6 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let count = match parse_usize(&args[4], "count") {
                Ok(value) => Some(value),
                Err(err) => return RespValue::Error(err),
            };
            let raw_filters = args
                .iter()
                .skip(5)
                .map(|filter| name_arg(filter))
                .collect::<Vec<_>>();
            let filters = match parse_feature_filters(raw_filters.iter().map(String::as_str)) {
                Ok(value) => value,
                Err(err) => return RespValue::Error(format!("ERR {err}")),
            };
            match execute(Command::FeatureQueryFiltered {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                count,
                filters,
            }) {
                Ok(CommandResponse::FeaturePoints { points }) => RespValue::Array(
                    points
                        .into_iter()
                        .map(|point| {
                            RespValue::Array(vec![
                                RespValue::Integer(point.timestamp_ms as i64),
                                RespValue::Bulk(Some(point.value)),
                            ])
                        })
                        .collect(),
                ),
                Ok(_) => RespValue::Error("ERR invalid fqueryfilterstr response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "FREPLACE" if args.len() == 6 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let timestamp_ms = match parse_u64(&args[4], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            status_ok(execute(Command::FeatureReplace {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                points: vec![FeaturePoint {
                    timestamp_ms,
                    value: args[5].clone(),
                }],
            }))
        }
        "FDEL" if args.len() == 2 => status_ok(execute(Command::FeatureDelete {
            key: name_arg(&args[1]),
        })),
        "FAGG" if args.len() == 5 || args.len() == 6 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let count = match args.get(5) {
                Some(value) => match parse_usize(value, "count") {
                    Ok(value) => Some(value),
                    Err(err) => return RespValue::Error(err),
                },
                None => None,
            };
            match execute(Command::FeatureAggQuery {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                aggregator: text_arg(&args[4]),
                count,
            }) {
                Ok(CommandResponse::Aggregate { value }) => RespValue::Integer(value),
                Ok(_) => RespValue::Error("ERR invalid fagg response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            }
        }
        "SEENCHECK" if args.len() == 4 => match parse_i64_arg(&args[3], "window_ms") {
            Ok(window_ms) if window_ms >= 0 => match execute(Command::SeenCheck {
                key: name_arg(&args[1]),
                member: args[2].clone(),
                window_ms: window_ms as u64,
            }) {
                Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
                Ok(_) => RespValue::Error("ERR invalid seencheck response".to_string()),
                Err(err) => RespValue::Error(format!("ERR {err}")),
            },
            Ok(_) => RespValue::Error("ERR window_ms must not be negative".to_string()),
            Err(err) => RespValue::Error(err),
        },
        "SEENCARD" if args.len() == 2 => match execute(Command::SeenCard {
            key: name_arg(&args[1]),
        }) {
            Ok(CommandResponse::Integer { value }) => RespValue::Integer(value),
            Ok(_) => RespValue::Error("ERR invalid seencard response".to_string()),
            Err(err) => RespValue::Error(format!("ERR {err}")),
        },
        "BUCKETTAKE" | "BUCKETPEEK" if args.len() == 5 => {
            let parse = |raw: &[u8], name: &str| -> Result<f64, String> {
                String::from_utf8_lossy(raw)
                    .parse::<f64>()
                    .map_err(|_| format!("ERR {name} is not a float"))
            };
            match (
                parse(&args[2], "tokens"),
                parse(&args[3], "capacity"),
                parse(&args[4], "refill_per_sec"),
            ) {
                (Ok(tokens), Ok(capacity), Ok(refill_per_sec)) => {
                    let key = name_arg(&args[1]);
                    let command_value = if command == "BUCKETTAKE" {
                        Command::BucketTake {
                            key,
                            tokens,
                            capacity,
                            refill_per_sec,
                        }
                    } else {
                        Command::BucketPeek {
                            key,
                            tokens,
                            capacity,
                            refill_per_sec,
                        }
                    };
                    match execute(command_value) {
                        Ok(CommandResponse::Members { members }) => RespValue::Array(
                            members
                                .into_iter()
                                .map(|value| RespValue::Bulk(Some(value)))
                                .collect(),
                        ),
                        Ok(_) => RespValue::Error("ERR invalid bucket response".to_string()),
                        Err(err) => RespValue::Error(format!("ERR {err}")),
                    }
                }
                (Err(err), _, _) | (_, Err(err), _) | (_, _, Err(err)) => {
                    RespValue::Error(err)
                }
            }
        }
        "CONTROLSTATEINCR" if args.len() == 4 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let amount = match parse_i64_arg(&args[3], "amount") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            status_ok(execute(Command::ControlStateIncrement {
                key: name_arg(&args[1]),
                timestamp_ms,
                amount,
            }))
        }
        "CONTROLSTATEINCROPT" if args.len() == 6 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let amount = match parse_i64_arg(&args[3], "amount") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let precision_ms = match parse_u64(&args[4], "precision_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let ttl_ms = match parse_u64(&args[5], "ttl_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            status_ok(execute(Command::ControlStateIncrementWithOptions {
                key: name_arg(&args[1]),
                timestamp_ms,
                amount,
                precision_ms: Some(precision_ms),
                ttl_ms: Some(ttl_ms),
                uuid: None,
            }))
        }
        "CONTROLSTATECHANGE" | "HCHANGE" if args.len() == 4 || args.len() == 6 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let (precision_ms, ttl_ms) = if args.len() == 6 {
                let precision_ms = match parse_u64(&args[4], "precision_ms") {
                    Ok(value) => value,
                    Err(err) => return RespValue::Error(err),
                };
                let ttl_ms = match parse_u64(&args[5], "ttl_ms") {
                    Ok(value) => value,
                    Err(err) => return RespValue::Error(err),
                };
                (Some(precision_ms), Some(ttl_ms))
            } else {
                (None, None)
            };
            let key = if command == "HCHANGE" {
                control_state_family_key_for_resp(ControlStateFamily::Counter, &name_arg(&args[1]))
            } else {
                name_arg(&args[1])
            };
            status_ok(execute(Command::ControlStateChangeAdd {
                key,
                timestamp_ms,
                value: args[3].clone(),
                precision_ms,
                ttl_ms,
                uuid: None,
                values: Vec::new(),
                dont_upgrade: None,
            }))
        }
        "CONTROLSTATECOUNT" if args.len() == 4 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            integer_response(execute(Command::ControlStateCount {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
            }))
        }
        // The precision is an OPTIONAL trailing argument, as the count is on
        // CONTROLSTATEDETAIL below: four-argument callers are unchanged.
        "CONTROLSTATEQUERY" if args.len() == 5 || args.len() == 6 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let precision_ms = if args.len() == 6 {
                match parse_u64(&args[5], "precision_ms") {
                    Ok(value) => Some(value),
                    Err(err) => return RespValue::Error(err),
                }
            } else {
                None
            };
            integer_response(execute(Command::ControlStateQuery {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                aggregator: text_arg(&args[4]),
                precision_ms,
                with_detail: false,
            }))
        }
        "CONTROLSTATEDETAIL" if args.len() == 4 || args.len() == 5 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let count = match args.get(4) {
                Some(value) => match parse_usize(value, "count") {
                    Ok(value) => Some(value),
                    Err(err) => return RespValue::Error(err),
                },
                None => None,
            };
            feature_points_response(execute(Command::ControlStateDetail {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                count,
            }))
        }
        "CONTROLSTATEHSET" | "COUNTERSET" | "CPCSET" | "DISTINCTSET" | "FOLSET" | "SELECTIONSET" if args.len() == 4 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let amount = match parse_i64_arg(&args[3], "amount") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            status_ok(execute(Command::ControlStateSet {
                family: control_state_family_for_command(&command),
                key: name_arg(&args[1]),
                timestamp_ms,
                amount,
            }))
        }
        "FOLSET" | "SELECTIONSET" if args.len() == 6 => {
            let occur_time_ms = match parse_u64(&args[3], "occur_time_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let ttl_ms = match parse_u64(&args[4], "ttl_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let selection_type = match upper(&args[5]).as_str() {
                "FIRST" => ControlStateSelectionType::First,
                "LAST" => ControlStateSelectionType::Last,
                value => return RespValue::Error(format!("ERR unsupported selection_type: {value}")),
            };
            status_ok(execute(Command::ControlStateSelectionSet {
                key: name_arg(&args[1]),
                value: args[2].clone(),
                occur_time_ms,
                ttl_ms,
                selection_type,
            }))
        }
        "FOLQUERY" | "SELECTIONQUERY" if args.len() == 2 => bytes_response(execute(Command::ControlStateSelectionQuery {
            key: name_arg(&args[1]),
        })),
        "HQUERY" | "COUNTERQUERY" | "CPCQUERY" | "DISTINCTQUERY" | "FOLQUERY" | "SELECTIONQUERY" if args.len() == 5 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            integer_response(execute(Command::ControlStateFamilyQuery {
                family: control_state_family_for_command(&command),
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
                aggregator: text_arg(&args[4]),
            }))
        }
        "HSETANDGET" | "COUNTERSETANDGET" | "CPCSETANDGET" | "DISTINCTSETANDGET" | "FOLSETANDGET" | "SELECTIONSETANDGET" if args.len() == 7 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let amount = match parse_i64_arg(&args[3], "amount") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let start_ms = match parse_u64(&args[4], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[5], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            integer_response(execute(Command::ControlStateSetAndGet {
                family: control_state_family_for_command(&command),
                key: name_arg(&args[1]),
                timestamp_ms,
                amount,
                start_ms,
                end_ms,
                aggregator: text_arg(&args[6]),
            }))
        }
        "HSETANDGETOPT" | "COUNTERSETANDGETOPT" | "CPCSETANDGETOPT" | "DISTINCTSETANDGETOPT" | "FOLSETANDGETOPT" | "SELECTIONSETANDGETOPT" if args.len() == 10 => {
            let timestamp_ms = match parse_u64(&args[2], "timestamp_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let amount = match parse_i64_arg(&args[3], "amount") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let start_ms = match parse_u64(&args[4], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[5], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let precision_ms = match parse_u64(&args[7], "precision_ms") {
                Ok(0) => None,
                Ok(value) => Some(value),
                Err(err) => return RespValue::Error(err),
            };
            let ttl_ms = match parse_u64(&args[8], "ttl_ms") {
                Ok(0) => None,
                Ok(value) => Some(value),
                Err(err) => return RespValue::Error(err),
            };
            let uuid = {
                let raw = text_arg(&args[9]);
                if raw.is_empty() {
                    None
                } else {
                    Some(raw)
                }
            };
            integer_response(execute(Command::ControlStateSetAndGetWithOptions {
                family: control_state_family_for_command(&command),
                key: name_arg(&args[1]),
                timestamp_ms,
                amount,
                start_ms,
                end_ms,
                aggregator: text_arg(&args[6]),
                precision_ms,
                ttl_ms,
                uuid,
            }))
        }
        "CONTROLSTATEMANAGER" if args.len() == 2 => hash_entries_response(execute(Command::ControlStateManager {
            key: name_arg(&args[1]),
            op_type: None,
            field_list: Vec::new(),
            start_offset: String::new(),
            end_offset: String::new(),
            is_distinct: false,
        })),
        // MANAGER op conformance: CONTROLSTATEMANAGER key op_type is_distinct [start_offset end_offset | field...]
        // op_type: QUERY(2)|FIELD_LIST(5)|FIELD_COUNT(6)|ALL_DATA_VALUE(7). is_distinct: 0/1.
        "CONTROLSTATEMANAGER" if args.len() >= 4 => {
            let op_type = text_arg(&args[2]);
            let is_distinct = matches!(name_arg(&args[3]).as_str(), "1" | "cpc" | "true");
            let op = op_type.trim().to_ascii_uppercase();
            let is_field_list = op == "5" || op == "FIELD_LIST";
            let is_query = op == "2" || op == "QUERY";
            let (field_list, start_offset, end_offset) = if is_field_list && args.len() >= 6 {
                (Vec::new(), name_arg(&args[4]), name_arg(&args[5]))
            } else if is_query {
                (
                    args[4..]
                        .iter()
                        .map(|arg| (name_arg(arg), String::new()))
                        .collect(),
                    String::new(),
                    String::new(),
                )
            } else {
                (Vec::new(), String::new(), String::new())
            };
            hash_entries_response(execute(Command::ControlStateManager {
                key: name_arg(&args[1]),
                op_type: Some(op_type),
                field_list,
                start_offset,
                end_offset,
                is_distinct,
            }))
        }
        "CONTROLSTATEDEBUG" if args.len() == 4 => {
            let start_ms = match parse_u64(&args[2], "start_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            let end_ms = match parse_u64(&args[3], "end_ms") {
                Ok(value) => value,
                Err(err) => return RespValue::Error(err),
            };
            hash_entries_response(execute(Command::ControlStateDebug {
                key: name_arg(&args[1]),
                start_ms,
                end_ms,
            }))
        }
        _ => RespValue::Error(format!("ERR unsupported command or arity: {command}")),
    }
}

/// Score syntax: plain float, -inf/+inf/inf, or a leading paren for an exclusive bound.
/// Answers (score, exclusive, was_infinite).
fn parse_score_arg(raw: &[u8]) -> Result<(f64, bool, bool), String> {
    let text = String::from_utf8_lossy(raw);
    let (body, exclusive) = match text.strip_prefix('(') {
        Some(rest) => (rest, true),
        None => (text.as_ref(), false),
    };
    match body.to_ascii_lowercase().as_str() {
        "-inf" => return Ok((f64::NEG_INFINITY, exclusive, true)),
        "inf" | "+inf" => return Ok((f64::INFINITY, exclusive, true)),
        _ => {}
    }
    body.parse::<f64>()
        .map(|score| (score, exclusive, false))
        .map_err(|_| "ERR min or max is not a float".to_string())
}

/// Engine z-range answers ride interleaved [member, score, member, score, ...]; the verb
/// decides whether the scores stay in the reply.
fn interleaved_members_response(members: Vec<Vec<u8>>, withscores: bool) -> RespValue {
    let values = members
        .chunks(2)
        .flat_map(|pair| {
            if withscores {
                pair.to_vec()
            } else {
                pair.first().cloned().into_iter().collect()
            }
        })
        .map(|value| RespValue::Bulk(Some(value)))
        .collect();
    RespValue::Array(values)
}

/// Apply a ZRANGEBYSCORE `LIMIT offset count` to interleaved [member, score, ...] pairs.
fn limit_member_pairs(members: Vec<Vec<u8>>, limit: Option<(i64, i64)>) -> Vec<Vec<u8>> {
    let Some((offset, count)) = limit else {
        return members;
    };
    if offset < 0 {
        return Vec::new();
    }
    let take = if count < 0 { usize::MAX } else { count as usize };
    members
        .chunks(2)
        .skip(offset as usize)
        .take(take)
        .flat_map(|pair| pair.iter().cloned())
        .collect()
}

/// Remove every member of an interleaved [member, score, ...] answer; replies the count removed.
fn remove_zset_members(
    key: &str,
    members: Vec<Vec<u8>>,
    execute: &mut impl FnMut(Command) -> Result<CommandResponse, String>,
) -> RespValue {
    let mut removed = 0;
    for pair in members.chunks(2) {
        match execute(Command::ZSetRemove {
            key: key.to_string(),
            member: pair[0].clone(),
        }) {
            Ok(CommandResponse::Integer { value }) => removed += value,
            Ok(_) => return RespValue::Error("ERR invalid zrem response".to_string()),
            Err(err) => return RespValue::Error(format!("ERR {err}")),
        }
    }
    RespValue::Integer(removed)
}
