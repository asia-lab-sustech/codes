//
// Created by nan42 on 12/5/23.
//

#include "codes/net/zte-network.h"

static struct router_state {
    //who am I
    unsigned int router_id;
    const char * anno; // TODO: do we need this?
    const local_param *params; // TODO: do we need this?

    //CHANGE: may need to be changed if linear storage is not desired
    //array/linked list based storage of info about ports/vcs
    tw_lpid* link_connections;  //TODO: connected LPs?
    tw_stime* next_output_available_time;  // TODO: what is this

    // message list
    message_list ***pending_msgs;
    message_list ***pending_msgs_tail;
    message_list ***queued_msgs;
    message_list ***queued_msgs_tail;
    int** vc_occupancy;
    int *in_send_loop;
    int *queued_count;

    //for reverse computation
    struct rc_stack * st;

    // TODO: what are the followings?
    //sampling and stats
    int64_t* link_traffic;
    tw_stime* last_buf_full;
    tw_stime* busy_time;
    tw_stime* busy_time_sample;
    struct local_router_sample * rsamples;
    int op_arr_size;
    int max_arr_size;
    long fwd_events, rev_events;
    int64_t * link_traffic_sample;
    char output_buf[4096];
    char output_buf2[4096];

    //CHANGE: add network specific data here
};



static void zte_router_event_handler(router_state *s, tw_bf *bf, LOCAL_MSG_STRUCT *msg, tw_lp *lp) {
    s->fwd_events++;
    rc_stack_gc(lp, s->st);
    assert(msg->magic == router_magic_num);
    switch(msg->type)
    {
        case R_SEND:
            router_packet_send(s, bf, msg, lp);
            break;

        case R_ARRIVE:
            router_packet_receive(s, bf, msg, lp);
            break;

        case R_BUFFER:
            router_buf_update(s, bf, msg, lp);
            break;

        default:
            printf("\n (%lf) [Router %d] Router Message type not supported %d dest "
                   "terminal id %d packet ID %d ", tw_now(lp), (int)lp->gid, msg->type,
                   (int)msg->dest_terminal_id, (int)msg->packet_ID);
            tw_error(TW_LOC, "Msg type not supported");
            break;
    }
}




static void router_packet_send(router_state *s, tw_bf *bf, zte_message *msg, tw_lp *lp) {
    tw_stime ts;
    tw_event *e;
    LOCAL_MSG_STRUCT *m;
    int output_port = msg->vc_index;

    std::vector<VC_Entry> entries;

    for(int i = 0; i < s->params->num_vcs; i++) {
        if(s->pending_msgs[output_port][i] != NULL) {
            VC_Entry tmp;
            tmp.vc = i; tmp.entry = s->pending_msgs[output_port][i];
            entries.push_back(tmp);
        }
    }

    if(entries.size() == 0) {
        bf->c1 = 1;
        s->in_send_loop[output_port] = 0;
        if(!s->queued_count[output_port] && !s->last_buf_full[output_port]) {
            bf->c2 = 1;
            msg->saved_busy_time = s->last_buf_full[output_port];
            s->last_buf_full[output_port] = tw_now(lp);
        }
        return;
    }

    if(s->last_buf_full[output_port])
    {
        bf->c3 = 1;
        msg->saved_rcv_time = s->busy_time[output_port];
        msg->saved_busy_time = s->last_buf_full[output_port];
        msg->saved_sample_time = s->busy_time_sample[output_port];
        s->busy_time[output_port] += (tw_now(lp) - s->last_buf_full[output_port]);
        s->busy_time_sample[output_port] += (tw_now(lp) - s->last_buf_full[output_port]);
        s->last_buf_full[output_port] = 0.0;
    }

    //CHANGE: no priorities among VCs; can be changed.
    int pick = tw_rand_integer(lp->rng, 0, entries.size() - 1);
    message_list* cur_entry = entries[pick].entry;
    int use_vc = entries[pick].vc;
    msg->output_chan = use_vc;

    int to_terminal = 1;
    double delay = s->params->cn_delay;

    if(output_port >= s->params->num_cn) {
        to_terminal = 0;
        delay = s->params->link_delay;
    }

    uint64_t num_chunks = cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size / s->params->chunk_size;
    if(msg->packet_size % s->params->chunk_size)
        num_chunks++;
    if(!num_chunks)
        num_chunks = 1;

    double bytetime;
    if((cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size % s->params->chunk_size)
       && (cur_entry->LOCAL_MSG_NAME_FROM_UNION.chunk_id == num_chunks - 1))
        bytetime = delay * (cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size % s->params->chunk_size);
    else
        bytetime = delay * s->params->chunk_size;

    ts = g_tw_lookahead + tw_rand_unif(lp->rng) + bytetime + s->params->router_delay;

    msg->saved_available_time = s->next_output_available_time[output_port];
    s->next_output_available_time[output_port] =
            maxd(s->next_output_available_time[output_port], tw_now(lp));
    s->next_output_available_time[output_port] += ts;

    ts = s->next_output_available_time[output_port] - tw_now(lp);

    // dest can be a router or a terminal, so we must check
    void * m_data;
    if (to_terminal) {
        assert(s->link_connections[output_port] == cur_entry->LOCAL_MSG_NAME_FROM_UNION.dest_terminal_id);
        e = model_net_method_event_new(s->link_connections[output_port],
                                       ts, lp, LOCAL_NETWORK_NAME, (void**)&m, &m_data);
    } else {
        e = model_net_method_event_new(s->link_connections[output_port],
                                       ts, lp, LOCAL_NETWORK_ROUTER_NAME, (void**)&m, &m_data);
    }
    memcpy(m, &cur_entry->LOCAL_MSG_NAME_FROM_UNION, sizeof(LOCAL_MSG_STRUCT));
    if (m->remote_event_size_bytes){
        memcpy(m_data, cur_entry->event_data, m->remote_event_size_bytes);
    }

    m->last_hop = ROUTER;
    m->intm_lp_id = lp->gid;
    m->vc_index = output_port;
    m->output_chan = use_vc;

    if((cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size % s->params->chunk_size)
       && (cur_entry->LOCAL_MSG_NAME_FROM_UNION.chunk_id == num_chunks - 1)) {
        bf->c11 = 1;
        s->link_traffic[output_port] +=  (cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size %
                                          s->params->chunk_size);
        s->link_traffic_sample[output_port] += (cur_entry->LOCAL_MSG_NAME_FROM_UNION.packet_size %
                                                s->params->chunk_size);
    } else {
        bf->c12 = 1;
        s->link_traffic[output_port] += s->params->chunk_size;
        s->link_traffic_sample[output_port] += s->params->chunk_size;
    }

    /* Determine the event type. If the packet has arrived at the final
     * destination router then it should arrive at the destination terminal
     * next.*/
    if(to_terminal) {
        m->type = T_ARRIVE;
        m->magic = terminal_magic_num;
    } else {
        /* The packet has to be sent to another router */
        m->type = R_ARRIVE;
        m->magic = router_magic_num;
    }
    tw_event_send(e);

    cur_entry = return_head(s->pending_msgs[output_port],
                            s->pending_msgs_tail[output_port], use_vc);
    rc_stack_push(lp, cur_entry, delete_message_list, s->st);

    s->next_output_available_time[output_port] -= s->params->router_delay;
    ts -= s->params->router_delay;

    LOCAL_MSG_STRUCT *m_new;
    ts = ts +  g_tw_lookahead * tw_rand_unif(lp->rng);
    e = model_net_method_event_new(lp->gid, ts, lp, LOCAL_NETWORK_ROUTER_NAME,
                                   (void**)&m_new, NULL);
    m_new->type = R_SEND;
    m_new->magic = router_magic_num;
    m_new->vc_index = output_port;
    tw_event_send(e);
    return;
}


static void router_packet_receive(router_state *s, tw_bf *bf, zte_message *msg, tw_lp *lp) {
    tw_stime ts;
    int next_port, next_vc, src_dim, next_dim, static_port;

    get_next_stop(s, msg, bf, &next_port, &next_vc, &src_dim, &next_dim, &static_port);

    message_list * cur_chunk = (message_list*)malloc(sizeof(message_list));
    init_message_list(cur_chunk, msg);

    if(msg->remote_event_size_bytes > 0) {
        void *m_data_src = model_net_method_get_edata(LOCAL_NETWORK_ROUTER_NAME, msg);
        cur_chunk->event_data = (char*)malloc(msg->remote_event_size_bytes);
        memcpy(cur_chunk->event_data, m_data_src, msg->remote_event_size_bytes);
    }

    int max_vc_size = s->params->cn_vc_size;
    if(next_port >= s->params->num_cn) {
        max_vc_size = s->params->vc_size;
    }

    cur_chunk->LOCAL_MSG_NAME_FROM_UNION.my_N_hop++;

    if(s->vc_occupancy[next_port][next_vc] + s->params->chunk_size
       <= max_vc_size) {
        bf->c2 = 1;
        router_credit_send(s, msg, lp);
        cur_chunk->port = next_port; cur_chunk->index = next_vc;
        append_to_message_list(s->pending_msgs[next_port],
                               s->pending_msgs_tail[next_port], next_vc, cur_chunk);
        s->vc_occupancy[next_port][next_vc] += s->params->chunk_size;
        if(s->in_send_loop[next_port] == 0) {
            bf->c3 = 1;
            LOCAL_MSG_STRUCT *m;
            ts = codes_local_latency(lp);
            tw_event *e = model_net_method_event_new(lp->gid, ts, lp,
                                                     LOCAL_NETWORK_ROUTER_NAME, (void**)&m, NULL);
            m->type = R_SEND;
            m->magic = router_magic_num;
            m->vc_index = next_port;
            tw_event_send(e);
            s->in_send_loop[next_port] = 1;
        }
    } else {
        bf->c4 = 1;
        cur_chunk->port = next_port; cur_chunk->index = next_vc;
        append_to_message_list(s->queued_msgs[next_port],
                               s->queued_msgs_tail[next_port], next_vc, cur_chunk);
        s->queued_count[next_port] += s->params->chunk_size;
    }

    msg->saved_vc = next_port;
    msg->saved_channel = next_vc;
    return;
}


static void router_buf_update(router_state *s, tw_bf *bf, zte_message *msg, tw_lp *lp) {
    int indx = msg->vc_index;
    int output_chan = msg->output_chan;
    s->vc_occupancy[indx][output_chan] -= s->params->chunk_size;

    int max_vc_size = s->params->vc_size;
    if(indx < s->params->num_cn) {
        max_vc_size = s->params->cn_vc_size;
    }

    if(s->queued_msgs[indx][output_chan] != NULL) {
        bf->c1 = 1;
        message_list *head = return_head(s->queued_msgs[indx],
                                         s->queued_msgs_tail[indx], output_chan);
        router_credit_send(s, &head->LOCAL_MSG_NAME_FROM_UNION, lp);
        head->port = indx; head->index = output_chan;
        append_to_message_list(s->pending_msgs[indx],
                               s->pending_msgs_tail[indx], output_chan, head);
        s->vc_occupancy[indx][output_chan] += s->params->chunk_size;
        s->queued_count[indx] -= s->params->chunk_size;
    }

    if(s->in_send_loop[indx] == 0 && (s->pending_msgs[indx][output_chan] != NULL))
        bf->c2 = 1;
    LOCAL_MSG_STRUCT *m;
    tw_stime ts = codes_local_latency(lp);
    tw_event *e = model_net_method_event_new(lp->gid, ts, lp, LOCAL_NETWORK_ROUTER_NAME,
                                             (void**)&m, NULL);
    m->type = R_SEND;
    m->vc_index = indx;
    m->magic = router_magic_num;
    s->in_send_loop[indx] = 1;
    tw_event_send(e);
}


