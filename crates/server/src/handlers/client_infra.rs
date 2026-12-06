use crate::handlers::{
    empty_response, invalid_arg_response, uuid_response, ReplicationCtx, REGISTRATION_UUID,
};
use codecs::cluster_view;
use protocol::fixed::try_read_i64_le;
use protocol::frame::Frame;
use security::optable::*;

pub(super) fn handle_client_infra(
    msg_type: i32,
    req: &[Frame],
    rctx: &ReplicationCtx<'_>,
) -> Option<Vec<Vec<Frame>>> {
    let cfg = rctx.cfg();
    let broker = rctx.broker();
    let schemas = rctx.schemas();
    let cluster = rctx.cluster();
    let conn_id = rctx.conn_id;
    let corr = rctx.corr;
    match msg_type {
        // ---- Compact schema service ----
        OP_CLIENT_SEND_SCHEMA => {
            let Some(schema) = codecs::schema::decode_schema(req, 1) else {
                return Some(invalid_arg_response("Invalid schema payload"));
            };
            schemas.put(schema);
            let self_uuid = cfg
                .members
                .get(cfg.self_index)
                .or_else(|| cfg.members.first())
                .map(|m| m.uuid)
                .unwrap_or((1, 1));
            Some(vec![codecs::schema::encode_uuid_list_response(
                OP_CLIENT_SEND_SCHEMA + 1,
                &[self_uuid],
            )])
        }
        OP_CLIENT_FETCH_SCHEMA => {
            let Some(id) = req.first().and_then(|f| try_read_i64_le(&f.content, 16)) else {
                return Some(invalid_arg_response("Missing schemaId"));
            };
            Some(vec![codecs::schema::encode_fetch_schema_response(
                OP_CLIENT_FETCH_SCHEMA + 1,
                schemas.get(id).as_ref(),
            )])
        }
        OP_CLIENT_SEND_ALL_SCHEMAS => Some(vec![empty_response(OP_CLIENT_SEND_ALL_SCHEMAS + 1)]),
        OP_CLIENT_ADD_CLUSTER_VIEW_LISTENER => {
            broker.register_cluster_view(conn_id, corr);
            let mem = cluster.member_tuples();
            let parts = cluster.partition_table();
            Some(vec![
                cluster_view::encode_response(),
                cluster_view::members_view_event(cluster.member_list_version, &mem),
                cluster_view::partitions_view_event(cluster.partition_list_version, &parts),
            ])
        }
        OP_CLIENT_LOCAL_BACKUP_LISTENER => Some(vec![uuid_response(
            OP_CLIENT_LOCAL_BACKUP_LISTENER + 1,
            REGISTRATION_UUID,
        )]),
        OP_CLIENT_CREATE_PROXY => Some(vec![empty_response(OP_CLIENT_CREATE_PROXY + 1)]),
        OP_CLIENT_STATISTICS => Some(vec![empty_response(OP_CLIENT_STATISTICS + 1)]),
        _ => None,
    }
}
