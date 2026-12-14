//
// Created by nan42 on 12/5/23.
//

#include "codes/net/zte-network.h"
#include "model-net-method.h"




/* compute node and router LP types */
tw_lptype local_lps[] = {
    // Terminal handling functions
    {
        (init_f) terminal_init, /* LP setup routine */
        (pre_run_f) NULL, /* Second stage LP initialization */
            (event_f) zte_terminal_event_handler, /* LP event handler routine */
        (revent_f) terminal_event_rc, /* LP Reverse event handler routine */
        (commit_f) NULL, /* LP Commit event routine */
        (final_f) terminal_final, /* Final handler routine */
        (map_f) codes_mapping, /* LP Mapping of LP gid -> remote PE routine */
        sizeof(terminal_state) /* Number of bytes that SV is for the LP */
    },
    {
        (init_f) router_setup,
        (pre_run_f) NULL,
            (event_f) zte_router_event_handler,
        (revent_f) router_rc_event_handler,
        (commit_f) NULL,
        (final_f) router_final,
        (map_f) codes_mapping,
        sizeof(router_state),
    },
    {NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0},
                };

extern "C" {
//CHANGE: use network specific struct names
struct model_net_method NETWORK_method  =
        {
                0,
                local_configure,
                local_register,
                local_packet_event,
                local_packet_event_rc,
                NULL,
                NULL,
                local_get_cn_lp_type,
                local_get_msg_sz,
                local_report_stats,
                NULL,
                NULL,
                NULL,//(event_f)local_sample_fn,
                NULL,//(revent_f)local_sample_rc_fn,
                (init_f)local_sample_init,
                NULL,//(final_f)local_sample_fin,
                NULL, // for ROSS instrumentation
                NULL  // for ROSS instrumentation
        };

struct model_net_method NETWORK_router_method =
        {
                0,
                NULL,
                router_register,
                NULL,
                NULL,
                NULL,
                NULL,
                router_get_lp_type,
                local_get_msg_sz,
                NULL,
                NULL,
                NULL,
                NULL,//(event_f)local_rsample_fn,
                NULL,//(revent_f)local_rsample_rc_fn,
                (init_f)local_rsample_init,
                NULL,//(final_f)local_rsample_fin,
                NULL, // for ROSS instrumentation
                NULL  // for ROSS instrumentation
        };

}
