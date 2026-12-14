//
// Created by nan42 on 12/5/23.
//

#include "codes/net/zte-network.h"


struct terminal_state {
    unsigned int terminal_lid; //what is my local id
    const char * anno; // TODO: do we need this?
    const local_param *params; // TODO: do we need this?

    //which router I am connected to
    unsigned int router_id;  // TODO: what is this?
    tw_lpid router_gid;

    // Each terminal will have input/output channel(s) with the router
    int** vc_occupancy; // NUM_VC
    tw_stime terminal_available_time;  // TODO: what is this

    //available messages to be sent
    message_list **terminal_msgs;
    message_list **terminal_msgs_tail;
    int terminal_length;  // TODO: what length? Bytes?
    int in_send_loop; // TODO: what is this?
    int issueIdle; // TODO: what is this?


    // TODO: what are the followings?
    //packet aggregation
    struct qhash_table *rank_tbl;
    //transient storage for reverse computation
    struct rc_stack * st;

    //stats collection
    uint64_t packet_counter;
    int packet_gen;
    int packet_fin;
    struct mn_stats local_stats_array[CATEGORY_MAX];
    tw_stime   total_time;
    uint64_t total_msg_size;
    double total_hops;
    long finished_msgs;
    long finished_chunks;
    long finished_packets;

    //sampling
    tw_stime last_buf_full;
    tw_stime busy_time;
    char output_buf[4096];
    long fin_chunks_sample;
    long data_size_sample;
    double fin_hops_sample;
    tw_stime fin_chunks_time;
    tw_stime busy_time_sample;
    char sample_buf[4096];
    struct local_cn_sample * sample_stat;
    int op_arr_size;
    int max_arr_size;
    /* for logging forward and reverse events */
    long fwd_events;
    long rev_events;
};


static void zte_terminal_event_handler(terminal_state *s, tw_bf *bf, LOCAL_MSG_STRUCT *msg, tw_lp *lp) {
    s->fwd_events++;
    assert(msg->magic == terminal_magic_num);
    rc_stack_gc(lp, s->st);
    switch(msg->type)
    {
        case T_GENERATE:
            terminal_packet_generate(s, bf, msg, lp);
            break;

        case T_ARRIVE:
            terminal_packet_arrive(s, bf, msg, lp);
            break;

        case T_SEND:
            terminal_packet_send(s, bf, msg, lp);
            break;

        case T_BUFFER:
            terminal_buf_update(s, bf, msg, lp);
            break;

        default:
            printf("\n LP %d Terminal message type not supported %d ", (int)lp->gid, msg->type);
            tw_error(TW_LOC, "Msg type not supported");
    }
}



static void packet_generate(terminal_state *s, tw_bf *bf, LOCAL_MSG_STRUCT *msg, tw_lp *lp) {
    packet_gen++;
    s->packet_gen++;

    tw_stime ts, nic_ts;

    assert(lp->gid != msg->dest_terminal_id);
    const local_param *p = s->params;

    int total_event_size;
    uint64_t num_chunks = msg->packet_size / p->chunk_size;
    if (msg->packet_size % s->params->chunk_size)
        num_chunks++;

    if(!num_chunks)
        num_chunks = 1;

    nic_ts = g_tw_lookahead + (msg->packet_size * s->params->cn_delay) +
             tw_rand_unif(lp->rng);

    msg->packet_ID = lp->gid + g_tw_nlp * s->packet_counter;
    for(int i = 0; i < p->n_dims; i++) {
        msg->hops[i] = 0;
    }
    msg->my_N_hop = 0;

    /* TODO: how do we get a better vc selection mechanism */
    //CHANGE: use only 1 VC for NIC to router transfer; VC selection mechanism on the NIC can be added here
    int use_vc = 0;
    msg->saved_channel = use_vc;

    for(uint64_t i = 0; i < num_chunks; i++)
    {
        message_list *cur_chunk = (message_list*)malloc(
                sizeof(message_list));
        init_message_list(cur_chunk, msg);

        if(msg->remote_event_size_bytes + msg->local_event_size_bytes > 0) {
            cur_chunk->event_data = (char*)malloc(
                    msg->remote_event_size_bytes + msg->local_event_size_bytes);
        }

        void * m_data_src = model_net_method_get_edata(LOCAL_NETWORK_NAME, msg);
        if (msg->remote_event_size_bytes){
            memcpy(cur_chunk->event_data, m_data_src, msg->remote_event_size_bytes);
        }
        if (msg->local_event_size_bytes){
            m_data_src = (char*)m_data_src + msg->remote_event_size_bytes;
            memcpy((char*)cur_chunk->event_data + msg->remote_event_size_bytes,
                   m_data_src, msg->local_event_size_bytes);
        }

        cur_chunk->LOCAL_MSG_NAME_FROM_UNION.chunk_id = i;
        cur_chunk->port = 0; cur_chunk->index = use_vc;
        append_to_message_list(s->terminal_msgs[0], s->terminal_msgs_tail[0],
                               use_vc, cur_chunk);
        s->terminal_length += s->params->chunk_size;
    }

    if(s->terminal_length < s->params->num_vcs * s->params->cn_vc_size) {
        model_net_method_idle_event(nic_ts, 0, lp);
    } else {
        bf->c11 = 1;
        s->issueIdle = 1;
    }

    if(s->in_send_loop == 0) {
        bf->c5 = 1;
        ts = codes_local_latency(lp);
        LOCAL_MSG_STRUCT *m;
        tw_event* e = model_net_method_event_new(lp->gid, ts, lp, LOCAL_NETWORK_NAME,
                                                 (void**)&m, NULL);
        m->type = T_SEND;
        m->magic = terminal_magic_num;
        s->in_send_loop = 1;
        tw_event_send(e);
    }

    total_event_size = model_net_get_msg_sz(LOCAL_NETWORK_NAME) +
                       msg->remote_event_size_bytes + msg->local_event_size_bytes;
    mn_stats* stat;
    stat = model_net_find_stats(msg->category, s->local_stats_array);
    stat->send_count++;
    stat->send_bytes += msg->packet_size;
    stat->send_time += p->cn_delay * msg->packet_size;
    if(stat->max_event_size < total_event_size)
        stat->max_event_size = total_event_size;

    return;
}

static void packet_arrive(terminal_state *s, tw_bf *bf, LOCAL_MSG_STRUCT *msg, tw_lp *lp) {

    assert(lp->gid == msg->dest_terminal_id);

    //total chunks expected in this message
    uint64_t total_chunks = msg->total_size / s->params->chunk_size;
    if(msg->total_size % s->params->chunk_size)
        total_chunks++;
    if(!total_chunks)
        total_chunks = 1;

    /* send credit back to router */
    tw_stime ts = g_tw_lookahead + s->params->credit_delay + tw_rand_unif(lp->rng);
    tw_event * buf_e;
    LOCAL_MSG_STRUCT * buf_msg;
    buf_e = model_net_method_event_new(msg->intm_lp_id, ts, lp,
                                       LOCAL_NETWORK_ROUTER_NAME, (void**)&buf_msg, NULL);
    buf_msg->magic = router_magic_num;
    buf_msg->vc_index = msg->vc_index;
    buf_msg->output_chan = msg->output_chan;
    buf_msg->type = R_BUFFER;
    tw_event_send(buf_e);

    //save stats
    /* Total overall finished chunks in simulation */
    N_finished_chunks++;
    /* Finished chunks on a LP basis */
    s->finished_chunks++;
    /* Finished chunks per sample */
    s->fin_chunks_sample++;

    assert(lp->gid != msg->src_terminal_id);

    // chunks part of this packet
    uint64_t num_chunks = msg->packet_size / s->params->chunk_size;
    if (msg->packet_size % s->params->chunk_size)
        num_chunks++;
    if(!num_chunks)
        num_chunks = 1;

    if(msg->chunk_id == num_chunks - 1)
    {
        bf->c31 = 1;
        s->packet_fin++;
        packet_fin++;
    }

    /* save the sample time */
    msg->saved_sample_time = s->fin_chunks_time;
    s->fin_chunks_time += (tw_now(lp) - msg->travel_start_time);
    /* save the total time per LP */
    msg->saved_avg_time = s->total_time;
    s->total_time += (tw_now(lp) - msg->travel_start_time);
    msg->saved_total_time = local_total_time;
    local_total_time += tw_now( lp ) - msg->travel_start_time;
    total_hops += msg->my_N_hop;
    s->total_hops += msg->my_N_hop;
    s->fin_hops_sample += msg->my_N_hop;

    mn_stats* stat = model_net_find_stats(msg->category, s->local_stats_array);
    msg->saved_rcv_time = stat->recv_time;
    stat->recv_time += (tw_now(lp) - msg->travel_start_time);

    /* Now retreieve the number of chunks completed from the hash and update
     * them */

    struct mn_hash_key key;
    key.message_id = msg->message_id;
    key.sender_id = msg->sender_lp;
    struct qhash_head *hash_link = NULL;
    struct mn_qhash_entry * tmp = NULL;
    hash_link = qhash_search(s->rank_tbl, &key);
    if(hash_link)
        tmp = qhash_entry(hash_link, struct mn_qhash_entry, hash_link);

    /* If an entry does not exist then create one */
    if(!tmp)
    {
        bf->c5 = 1;
        struct mn_qhash_entry * d_entry = (struct mn_qhash_entry *)
                malloc(sizeof(struct mn_qhash_entry));
        d_entry->num_chunks = 0;
        d_entry->key = key;
        d_entry->remote_event_data = NULL;
        d_entry->remote_event_size = 0;
        qhash_add(s->rank_tbl, &key, &(d_entry->hash_link));

        hash_link = &(d_entry->hash_link);
        tmp = d_entry;
    }

    assert(tmp);
    tmp->num_chunks++;

    if(msg->chunk_id == num_chunks - 1)
    {
        bf->c1 = 1;
        stat->recv_count++;
        stat->recv_bytes += msg->packet_size;
        N_finished_packets++;
        s->finished_packets++;
    }

    /* if its the last chunk of the packet then handle the remote event data */
    if(msg->remote_event_size_bytes > 0 && !tmp->remote_event_data)
    {
        /* Retreive the remote event entry */
        void *m_data_src = model_net_method_get_edata(LOCAL_NETWORK_NAME, msg);
        tmp->remote_event_data = (char*)malloc(msg->remote_event_size_bytes);
        assert(tmp->remote_event_data);
        tmp->remote_event_size = msg->remote_event_size_bytes;
        memcpy(tmp->remote_event_data, m_data_src, msg->remote_event_size_bytes);
    }

    if (local_max_latency < tw_now( lp ) - msg->travel_start_time) {
        bf->c3 = 1;
        msg->saved_available_time = local_max_latency;
        local_max_latency = tw_now( lp ) - msg->travel_start_time;
    }

    if(tmp->num_chunks >= total_chunks)
    {
        bf->c7 = 1;

        N_finished_msgs++;
        total_msg_sz += msg->total_size;
        s->total_msg_size += msg->total_size;
        s->data_size_sample += msg->total_size;
        s->finished_msgs++;

        if(tmp->remote_event_data && tmp->remote_event_size > 0) {
            bf->c8 = 1;
            send_remote_event(s, msg, lp, bf, tmp->remote_event_data,
                              tmp->remote_event_size);
        }

        /* Remove the hash entry */
        qhash_del(hash_link);
        rc_stack_push(lp, tmp, free_tmp, s->st);
    }
    return;
}

static void packet_send(terminal_state *s, tw_bf *bf, zte_message *msg, tw_lp *lp) {

    tw_stime ts;
    tw_event *e;
    LOCAL_MSG_STRUCT *m;
    tw_lpid router_id;

    std::vector<VC_Entry> entries;
    bool noEmptyVC = false;

    for(int i = 0; i < s->params->num_vcs; i++) {
        if(s->terminal_msgs[0][i] != NULL) {
            if(s->vc_occupancy[0][i] + s->params->chunk_size <= s->params->cn_vc_size) {
                VC_Entry tmp;
                tmp.vc = i; tmp.entry = s->terminal_msgs[0][i];
                entries.push_back(tmp);
            } else {
                noEmptyVC = true;
            }
        }
    }

    if(entries.size() == 0) {
        bf->c1 = 1;
        s->in_send_loop = 0;
        if(noEmptyVC && !s->last_buf_full) {
            bf->c3 = 1;
            msg->saved_busy_time = s->last_buf_full;
            s->last_buf_full = tw_now(lp);
        }
        return;
    }

    if(s->last_buf_full > 0.0)
    {
        bf->c4 = 1;
        msg->saved_total_time = s->busy_time;
        msg->saved_busy_time = s->last_buf_full;
        msg->saved_sample_time = s->busy_time_sample;

        s->busy_time += (tw_now(lp) - s->last_buf_full);
        s->busy_time_sample += (tw_now(lp) - s->last_buf_full);
        s->last_buf_full = 0.0;
    }

    //CHANGE: randomly pick the VC to send on (by default only VC 0 is filed); can be changed.
    int pick = tw_rand_integer(lp->rng, 0, entries.size() - 1);
    message_list* cur_entry = entries[pick].entry;
    int use_vc = entries[pick].vc;
    msg->saved_channel = use_vc;

    uint64_t num_chunks = cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size/s->params->chunk_size;
    if(cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size % s->params->chunk_size)
        num_chunks++;

    if(!num_chunks)
        num_chunks = 1;

    tw_stime delay;
    if((cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size % s->params->chunk_size)
       && (cur_entry->LOCAL_MSG_NAME_FROM_UNION.chunk_id == num_chunks - 1))
        delay = (cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size % s->params->chunk_size) *
                s->params->cn_delay;
    else
        delay = s->params->chunk_size * s->params->cn_delay;

    msg->saved_available_time = s->terminal_available_time;
    ts = g_tw_lookahead + delay + tw_rand_unif(lp->rng);
    s->terminal_available_time = maxd(s->terminal_available_time, tw_now(lp));
    s->terminal_available_time += ts;

    ts = s->terminal_available_time - tw_now(lp);
    void * remote_event;
    e = model_net_method_event_new(s->router_gid, ts, lp, LOCAL_NETWORK_ROUTER_NAME,
                                   (void**)&m, &remote_event);
    memcpy(m, &cur_entry->LOCAL_MSG_NAME_FROM_UNION, sizeof(LOCAL_MSG_STRUCT));
    if (m->remote_event_size_bytes){
        memcpy(remote_event, cur_entry->event_data, m->remote_event_size_bytes);
    }

    m->type = R_ARRIVE;
    m->src_terminal_id = lp->gid;
    m->vc_index = 0;
    m->output_chan = use_vc;
    m->last_hop = TERMINAL;
    m->magic = router_magic_num;
    m->local_event_size_bytes = 0;
    tw_event_send(e);

    if(cur_entry->LOCAL_MSG_NAME_FROM_UNION.chunk_id == num_chunks - 1 &&
       (cur_entry->LOCAL_MSG_NAME_FROM_UNION.local_event_size_bytes > 0)) {
        bf->c2 = 1;
        tw_stime local_ts = codes_local_latency(lp);
        tw_event *e_new = tw_event_new(cur_entry->LOCAL_MSG_NAME_FROM_UNION.sender_lp, local_ts, lp);
        void * m_new = tw_event_data(e_new);
        void *local_event = (char*)cur_entry->event_data +
                            cur_entry->LOCAL_MSG_NAME_FROM_UNION.remote_event_size_bytes;
        memcpy(m_new, local_event, cur_entry->LOCAL_MSG_NAME_FROM_UNION.local_event_size_bytes);
        tw_event_send(e_new);
    }
    s->packet_counter++;
    s->vc_occupancy[0][use_vc] += s->params->chunk_size;
    cur_entry = return_head(s->terminal_msgs[0], s->terminal_msgs_tail[0], use_vc);
    rc_stack_push(lp, cur_entry, delete_message_list, s->st);
    s->terminal_length -= s->params->chunk_size;

    LOCAL_MSG_STRUCT *m_new;
    ts += tw_rand_unif(lp->rng);
    e = model_net_method_event_new(lp->gid, ts, lp, LOCAL_NETWORK_NAME,
                                   (void**)&m_new, NULL);
    m_new->type = T_SEND;
    m_new->magic = terminal_magic_num;
    tw_event_send(e);

    if(s->issueIdle) {
        bf->c5 = 1;
        s->issueIdle = 0;
        ts += tw_rand_unif(lp->rng);
        model_net_method_idle_event(ts, 0, lp);
    }
    return;
}

static void terminal_buf_update(terminal_state *s, tw_bf *bf, zte_message *msg, tw_lp *lp) {
    s->vc_occupancy[0][msg->output_chan] -= s->params->chunk_size;

    if(s->in_send_loop == 0) {
        int do_send = 0;
        for(int i = 0; i < s->params->num_vcs; i++) {
            if(s->terminal_msgs[0][i] != NULL) {
                do_send = 1;
                break;
            }
        }
        if(do_send) {
            LOCAL_MSG_STRUCT *m;
            bf->c1 = 1;
            tw_stime ts = codes_local_latency(lp);
            tw_event* e = model_net_method_event_new(lp->gid, ts, lp, LOCAL_NETWORK_NAME,
                                                     (void**)&m, NULL);
            m->type = T_SEND;
            m->magic = terminal_magic_num;
            s->in_send_loop = 1;
            tw_event_send(e);
        }
    }
    return;
}


static void terminal_init(terminal_state *s, tw_lp *lp) {
    int i;
    char anno[MAX_NAME_LENGTH];

    s->packet_gen = 0;
    s->packet_fin = 0;

    codes_mapping_get_lp_info(lp->gid, lp_group_name, &mapping_grp_id, NULL,
                              &mapping_type_id, anno, &mapping_rep_id, &mapping_offset);

    if (anno[0] == '\0') {
        s->anno = NULL;
        s->params = &all_params[num_params-1];
    } else {
        s->anno = strdup(anno);
        int id = configuration_get_annotation_index(anno, anno_map);
        s->params = &all_params[id];
    }

    int num_lps = codes_mapping_get_lp_count(lp_group_name, 0, LP_CONFIG_NM_TERM,
                                             s->anno, 0);

    if(num_lps != s->params->total_terminals) {
        tw_error(TW_LOC, "Number of terminals LP does not match number of nodes\n");
    }

    s->terminal_id = codes_mapping_get_lp_relative_id(lp->gid, 0, 0);

    s->router_id = (int)s->terminal_id / s->params->num_cn;
    s->router_gid = codes_mapping_get_lpid_from_relative(s->router_id, NULL,
                                                         LP_CONFIG_NM_ROUT, s->anno, 1);

    s->terminal_available_time = 0.0;
    s->packet_counter = 0;
    s->finished_msgs = 0;
    s->finished_chunks = 0;
    s->finished_packets = 0;
    s->total_time = 0.0;
    s->total_msg_size = 0;

    s->last_buf_full = 0.0;
    s->busy_time = 0.0;

    s->fwd_events = 0;
    s->rev_events = 0;

    rc_stack_create(&s->st);
    s->vc_occupancy = (int **)malloc(sizeof(int*));

    s->vc_occupancy[0] = (int*)malloc(s->params->num_vcs * sizeof(int));
    for(i = 0; i < s->params->num_vcs; i++ ) {
        s->vc_occupancy[0][i] = 0;
    }

    s->rank_tbl = qhash_init(mn_rank_hash_compare, mn_hash_func, HASH_TABLE_SIZE);

    if(!s->rank_tbl)
        tw_error(TW_LOC, "\n Hash table not initialized! ");

    s->terminal_msgs = (message_list ***)malloc(sizeof(message_list**));
    s->terminal_msgs_tail = (message_list ***)malloc(sizeof(message_list**));
    s->terminal_msgs[0] =
            (message_list **)malloc(s->params->num_vcs * sizeof(message_list*));
    s->terminal_msgs_tail[0] =
            (message_list **)malloc(s->params->num_vcs * sizeof(message_list*));
    for(i = 0; i < s->params->num_vcs; i++ ) {
        s->terminal_msgs[0][i] = NULL;
        s->terminal_msgs_tail[0][i] = NULL;
    }
    s->terminal_length = 0;
    s->in_send_loop = 0;
    s->issueIdle = 0;

    return;
}

