//
// Created by nan42 on 12/5/23.
//

#ifndef CODES_ZTE_NETWORK_H
#define CODES_ZTE_NETWORK_H

#include <ross.h>
#define LOCAL_MSG_STRUCT zte_message

extern void zte_register_evtrace();

/* Global variable for modelnet output directory name */
extern char *modelnet_stats_dir;



/* event types */
enum event_t
{
    T_GENERATE=1,
    T_ARRIVE,
    T_SEND,
    T_BUFFER,
    R_SEND,
    R_ARRIVE,
    R_BUFFER,
};

/* this message is used for both zte compute nodes and routers */
typedef struct zte_message zte_message;

/* The internal state of the router */
typedef struct router_state router_state;

/* The internal state of the terminal */
typedef struct terminal_state terminal_state;

/**
 * Event handler of the router
 * @param s
 * @param bf
 * @param msg
 * @param lp
 */
static void zte_router_event_handler(router_state * s, tw_bf * bf, LOCAL_MSG_STRUCT * msg,
                                     tw_lp * lp);

/**
 * Event handler of the terminal
 * @param s
 * @param bf
 * @param msg
 * @param lp
 */
static void zte_terminal_event_handler(terminal_state * s,
                                       tw_bf * bf,
                                       LOCAL_MSG_STRUCT * msg,
                                       tw_lp * lp );

/**
 * Sub-event handler of the router.
 * routes the current packet to the next stop
 * @param s
 * @param bf
 * @param msg
 * @param lp
 */
static void router_packet_send( router_state * s,
                                tw_bf * bf,
                                LOCAL_MSG_STRUCT * msg, tw_lp * lp);

//CHANGE: may need to modify to add network-specific handling of packets
/* Packet arrives at the router and a credit is sent back to the sending terminal/router */
static void router_packet_receive( router_state * s,
                                   tw_bf * bf,
                                   LOCAL_MSG_STRUCT * msg,
                                   tw_lp * lp );

/* Update the buffer space associated with this router LP */
static void router_buf_update(router_state * s, tw_bf * bf, LOCAL_MSG_STRUCT * msg, tw_lp * lp);


/**
 * Sub-event handler of the terminal.
 * Generate packet at the current compute node.
 * @param s
 * @param bf
 * @param msg
 * @param lp
 */
static void terminal_packet_generate(terminal_state * s, tw_bf * bf, LOCAL_MSG_STRUCT * msg,
                                     tw_lp * lp);


/**
 * Sub-event handler of the terminal.
 * Packet arrives at the destination terminal
 * @param s
 * @param bf
 * @param msg
 * @param lp
 */
static void terminal_packet_arrive(terminal_state * s, tw_bf * bf, LOCAL_MSG_STRUCT * msg,
                                   tw_lp * lp);


/* update the compute node-router channel buffer */
static void terminal_buf_update(terminal_state * s,
                    tw_bf * bf,
                    LOCAL_MSG_STRUCT * msg,
                    tw_lp * lp);


/* sends the packet from the current compute node to the attached router */
static void terminal_packet_send(terminal_state * s, tw_bf * bf, LOCAL_MSG_STRUCT * msg,
                                 tw_lp * lp);


/**
 * Initialize a compute node terminal
 * @param s
 * @param lp
 */
static void terminal_init( terminal_state * s, tw_lp * lp );



struct zte_message
{
    /* magic number */
    int magic;
    /* flit travel start time*/
    tw_stime travel_start_time;
    /* packet ID of the flit  */
    unsigned long long packet_ID;
    /* event type of the flit */
    short  type;
    /* category: comes from codes */
    char category[CATEGORY_NAME_MAX];
    /* final destination LP ID, this comes from codes can be a server or any other LP type*/
    tw_lpid final_dest_gid;
    /*sending LP ID from CODES, can be a server or any other LP type */
    tw_lpid sender_lp;
    tw_lpid sender_mn_lp; // source modelnet id
    /* destination terminal ID of the message */
//  int dest_num; replaced with dest_terminal_id
    tw_lpid dest_terminal_id;
    /* source terminal ID of the zte */
    unsigned int src_terminal_id;
    /* Intermediate LP ID from which this message is coming */
    unsigned int intm_lp_id;
    short saved_vc;
    short saved_off;
    int last_hop;
    int intm_id; //to find which port I connect to sender with

    /* message originating router id */
    unsigned int origin_switch_id;

    /* number of hops traversed by the packet */
    short my_N_hop;

    // For buffer message
    short vc_index;
    short rail_id;
    short vc_off;
    int is_pull;
    model_net_event_return event_rc;
    uint64_t pull_size;

    /* for reverse computation */
    int path_type;
    tw_stime saved_available_time;
    tw_stime saved_credit_time;
    uint64_t packet_size;
    tw_stime msg_start_time;
    tw_stime saved_busy_time;
    tw_stime saved_sample_time;
    tw_stime saved_avg_time;
    tw_stime saved_rcv_time;
    tw_stime saved_total_time;

    /* For routing */
    uint64_t chunk_id;
    uint64_t total_size;
    uint64_t message_id;

    /* meta data to aggregate packets into a message at receiver */
    uint64_t msg_size;
    uint64_t src_nic;
    uint64_t uniq_id;
    uint64_t saved_size;

    int remote_event_size_bytes;
    int local_event_size_bytes;

};


#endif //CODES_ZTE_NETWORK_H



