# Databricks notebook source
# MAGIC %md
# MAGIC ## Mapeos Bronze to Silver

# COMMAND ----------

# MAGIC %md
# MAGIC ### Campaigns

# COMMAND ----------

CAMPAIGNS_SILVER_TABLE = "campaigns"
CAMPAIGNS_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("camp_id", "campaign_id", "bigint"),
    ("camp_name", "cp_int_name", "string"),
    ("camp_desc", "cp_int_desc", "string"),
    ("ext_code", "ext_code", "string"),
    ("camp_start", "cp_start_time", "timestamp"),
    ("camp_end", "cp_end_time", "timestamp"),
    ("camp_close", "cp_close_time", "timestamp"),
    ("camp_exp_sec", "cp_exp_td_sec", "decimal(18,0)"),
    ("camp_status", "status", "string"),
    ("camp_priority", "campaign_order", "int"),
    ("mult_redemption", "multiple_redemptions", "string"),
    ("cancel_cond", "cancel_conds", "string"),
    ("num_trigger", "num_trigger", "int"),
    ("wagering_pct", "wagering_pct", "decimal(28,2)"),
    ("bonus_name", "bn_int_name", "string"),
    ("bonus_type", "bonus_type", "string"),
    ("bonus_val_type", "bonus_val_type", "string"),
    ("bonus_exp", "bn_exp_date", "timestamp"),
    ("bonus_exp_sec", "bn_exp_td_sec", "bigint"),
    ("split_token", "split_token", "string"),
    ("refund_on_void", "refund_on_void", "string"),
    ("last_update", "last_update", "timestamp"),
    ("operator", "operator_code", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Customer

# COMMAND ----------

CUSTOMER_RPT_SILVER_TABLE = "customer"
CUSTOMER_RPT_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("cust_id", "cust_id", "bigint"),
    ("cust_username", "username", "string"),
    ("player_code", "Player_Code", "bigint"),
    ("cust_first_name", "first_name", "string"),
    ("cust_last_name", "last_name", "string"),
    ("cust_seg_name", "cust_segment_name", "string"),
    ("allow_bonuses", "allow_bonuses", "string"),
    ("cust_ccy", "ccy_code", "string"),
    ("cust_rating", "limit_mult", "decimal(10,2)"),
    ("cust_rating_inplay", "limit_mult_inplay", "decimal(10,2)"),
    ("cust_stake_limit", "limit_stk", "decimal(10,2)"),
    ("cust_stake_limit_inplay", "limit_stk_inplay", "decimal(10,2)"),
    ("operator", "operator_code", "string"),
    ("agent_id", "aff_id", "string"),
    ("casino_id", "casino_name", "string"),
    ("test_cust", "is_test_cust", "string"),
    ("creation_date", "cr_date", "timestamp"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### CustRateChange

# COMMAND ----------

CUST_RATE_CHANGE_SILVER_TABLE = "custratechange"
CUST_RATE_CHANGE_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("username", "username", "string"),
    ("player_code", "player_code", "int"),
    ("changed_rating", "rating_type", "string"),
    ("cust_segment", "cust_segment_name", "string"),
    ("inplay_delay", "inplay_delay", "int"),
    ("sport", "sport_name", "string"),
    ("class", "class_name", "string"),
    ("type", "type_name", "string"),
    ("rating_pct", "limit_mult", "string"),
    ("inplay_rating_pct", "limit_mult_inplay", "string"),
    ("limit_stake", "limit_stk", "string"),
    ("limit_stake_inplay", "limit_stk_inplay", "string"),
    ("allow_overask", "allow_overask", "string"),
    ("last_updated", "last_updated", "timestamp"),
    ("casino_id", "casino_name", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]


# COMMAND ----------

# MAGIC %md
# MAGIC ### BetPlacedSummary

# COMMAND ----------

BET_PLACED_SUMMARY_SILVER_TABLE = "placed_bets"
BET_PLACED_SUMMARY_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("betslip_id", "betslip_id", "bigint"),
    ("betslip_status", "betslip_status", "string"),
    ("bet_id", "bet_id", "bigint"),
    ("bet_type", "bet_type", "string"),
    ("placed_at", "cr_date", "timestamp"),
    ("bet_status", "bet_status", "string"),
    ("referred", "referred", "string"),
    ("cancel_rsn", "cancel_reason", "string"),
    ("leg_no", "leg_no", "int"),
    ("part_no", "part_no", "int"),
    ("leg_sort", "leg_sort", "string"),
    ("seln_id", "seln_id", "bigint"),
    ("seln_name", "seln_name", "string"),
    ("seln_sort", "seln_sort", "string"),
    ("mkt_id", "mkt_id", "bigint"),
    ("mkt_name", "mkt_name", "string"),
    ("mkt_sort", "mkt_sort", "string"),
    ("ev_id", "ev_id", "bigint"),
    ("ev_name", "entity_name", "string"),
    ("ev_start_time", "start_time", "timestamp"),
    ("meeting_name", "meeting_name", "string"),
    ("race_type", "racing_type", "string"),
    ("type_id", "sb_type_id", "bigint"),
    ("type_name", "type_name", "string"),
    ("class_id", "sb_class_id", "bigint"),
    ("class_name", "class_name", "string"),
    ("sport_code", "sport_code", "string"),
    ("sport_name", "sport_name", "string"),
    ("cust_id", "cust_id", "bigint"),
    ("username", "username", "string"),
    ("player_code", "player_code", "string"),
    ("ccy_code", "bet_ccy_code", "string"), 
    ("lines", "num_lines", "int"),
    ("spl", "stake_per_line", "decimal(22,2)"),
    ("spl_bccy", "spl_bccy", "decimal(22,2)"),
    ("stk", "stake", "decimal(22,2)"),
    ("stk_bccy", "stake_base_ccy", "decimal(22,2)"),
    ("bonus_id", "bonus_id", "bigint"),
    ("camp_id", "campaign_id", "bigint"),
    ("bonus_stk", "bonus_stake_used", "decimal(22,2)"),
    ("bonus_stk_bccy", "bonus_stake_base_ccy", "decimal(22,2)"),
    ("bonus_bal_stk", "bonus_bal_stake", "decimal(22,2)"),
    ("bonus_bal_stk_bccy", "bonus_bal_stake_bccy", "decimal(22,2)"),
    ("inplay", "is_inplay", "string"),
    ("prc_type", "prc_type", "string"),
    ("prc", "dec_prc", "decimal(22,2)"),
    ("ew_sort", "ew_sort", "string"),
    ("view_id", "view_id", "int"),
    ("channel", "channel", "string"),
    ("operator", "operator_code", "string"),
    ("src_name", "src_name", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### BetSettledSummary

# COMMAND ----------

# BetSettledSummary
BET_SETTLED_SUMMARY_SILVER_TABLE = "settled_bets"
BET_SETTLED_SUMMARY_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("bet_id", "bet_id", "bigint"),
    ("date", "settled_at", "timestamp"),
    ("bet_status", "status", "string"),
    ("leg_no", "leg_no", "int"),
    ("part_no", "part_no", "int"),
    ("leg_sort", "Leg_Sort", "string"), 
    ("seln_id", "seln_id", "bigint"),
    ("seln_name", "seln_name", "string"),
    ("seln_sort", "seln_sort", "string"),
    ("mkt_id", "mkt_id", "bigint"),
    ("mkt_name", "mkt_name", "string"),
    ("mkt_sort", "mkt_sort", "string"),
    ("ev_id", "ev_id", "bigint"),
    ("ev_name", "entity_name", "string"),
    ("ev_start_time", "start_time", "timestamp"),
    ("type_id", "sb_type_id", "bigint"),
    ("type_name", "type_name", "string"),
    ("class_id", "sb_class_id", "bigint"),
    ("class_name", "class_name", "string"),
    ("sport_code", "sport_code", "string"),
    ("sport_name", "sport_name", "string"),
    ("sp_prc", "dec_prc", "decimal(22,2)"),
    ("cust_id", "cust_id", "bigint"),
    ("username", "username", "string"),
    ("player_code", "PlayerCode", "bigint"), 
    ("lines", "num_lines", "int"),
    ("lines_win", "num_lines_win", "int"),
    ("lines_lose", "num_lines_lose", "int"),
    ("lines_void", "num_lines_void", "int"),
    ("ccy_code", "bet_ccy_code", "string"),
    ("bonus_id", "bonus_id", "bigint"),
    ("camp_id", "campaign_id", "bigint"),
    ("tot_ret", "tot_ret", "decimal(22,2)"),
    ("tot_ret_bccy", "tot_ret_bccy", "decimal(22,2)"),
    ("cash_ret", "cash_ret", "decimal(22,2)"),
    ("cash_ret_bccy", "cash_ret_bccy", "decimal(22,2)"),
    ("bonus_bal_ret", "bb_ret", "decimal(22,2)"),
    ("bonus_bal_ret_bccy", "bb_ret_bccy", "decimal(22,2)"),
    ("cash_rfd", "cash_rfd", "decimal(22,2)"),
    ("cash_rfd_bccy", "cash_rfd_bccy", "decimal(22,2)"),
    ("bonus_bal_rfd", "bonus_bal_refund", "decimal(22,2)"),
    ("bonus_bal_rfd_bccy", "bonus_bal_refund_bccy", "decimal(22,2)"),
    ("token_rfd", "token_rfd", "decimal(22,2)"),
    ("token_rfd_bccy", "token_rfd_bccy", "decimal(22,2)"),
    ("cash_out_stk", "cash_out_stake", "decimal(22,2)"),
    ("cash_out_stk_bccy", "cash_out_stake_bccy", "decimal(22,2)"),
    ("cash_out_ret", "cash_out_win", "decimal(22,2)"),
    ("cash_out_ret_bccy", "cash_out_win_bccy", "decimal(22,2)"),
    ("view_id", "view_id", "int"),
    ("channel", "channel", "string"),
    ("operator", "operator_code", "string"),
    ("src_name", "src_name", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### EventSettled

# COMMAND ----------

# EventSettled
EVENT_SETTLED_SILVER_TABLE = "event_settled"
EVENT_SETTLED_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("settled_at", "settled_at", "timestamp"),
    ("event_id", "ev_id", "bigint"),
    ("event", "entity_name", "string"),
    ("in_play", "is_inplay", "string"),
    ("start_time", "start_time", "timestamp"),
    ("end_time", "end_time", "timestamp"),
    ("type_id", "sb_type_id", "bigint"),
    ("type", "type_name", "string"),
    ("class_id", "sb_class_id", "bigint"),
    ("class", "class_name", "string"),
    ("sport_code", "sport_code", "string"),
    ("sport_name", "sport_name", "string"),
    ("ccy", "bet_ccy_code", "string"),
    ("tot_stk", "stk", "decimal(22,2)"),
    ("tot_stk_bccy", "stk_bccy", "decimal(22,2)"),
    ("cash_stk", "cash_stk", "decimal(22,2)"),
    ("cash_stk_bccy", "cash_stk_bccy", "decimal(22,2)"),
    ("bonus_stk", "bonus_stk", "decimal(22,2)"),
    ("bonus_stk_bccy", "bonus_stk_bccy", "decimal(22,2)"),
    ("bonus_bal_stk", "bonus_bal_stk", "decimal(22,2)"),
    ("bonus_bal_stk_bccy", "bonus_bal_stk_bccy", "decimal(22,2)"),
    ("tot_win", "win", "decimal(22,2)"),
    ("tot_win_bccy", "win_bccy", "decimal(22,2)"),
    ("cash_win", "cash_win", "decimal(22,2)"),
    ("cash_win_bccy", "cash_win_bccy", "decimal(22,2)"),
    ("bonus_win", "bonus_win", "decimal(22,2)"),
    ("bonus_win_bccy", "bonus_win_bccy", "decimal(22,2)"),
    ("bonus_bal_win", "bonus_bal_win", "decimal(22,2)"),
    ("bonus_bal_win_bccy", "bonus_bal_win_bccy", "decimal(22,2)"),
    ("tot_rfd", "rfd", "decimal(22,2)"),
    ("tot_rfd_bccy", "rfd_bccy", "decimal(22,2)"),
    ("cash_rfd", "cash_rfd", "decimal(22,2)"),
    ("cash_rfd_bccy", "cash_rfd_bccy", "decimal(22,2)"),
    ("bonus_bal_rfd", "bonus_bal_rfd", "decimal(22,2)"),
    ("bonus_bal_rfd_bccy", "bonus_bal_rfd_bccy", "decimal(22,2)"),
    ("p_l", "cash_profit", "decimal(22,2)"),
    ("p_l_bccy", "cash_profit_bccy", "decimal(22,2)"),
    ("lines", "num_lines", "int"),
    ("view_id", "view_id", "int"),
    ("channel", "channel", "string"),
    ("trader_id", "trader_id", "int"),
    ("operator", "operator_code", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### ResettledBets

# COMMAND ----------

# ResettledBets
RESETTLED_BETS_SILVER_TABLE = "resettled_bets"
RESETTLED_BETS_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("cust_name", "cust_name", "string"),
    ("placed_at", "placed_at", "timestamp"),
    ("cust_id", "cust_id", "bigint"),
    ("cust_username", "cust_username", "string"),
    ("bet", "bet_id", "bigint"),
    ("betslip", "betslip_id", "bigint"),
    ("unit_stk", "unit_stake", "string"),
    ("bet_type", "bet_type", "string"),
    ("selection", "seln_detail", "string"),
    ("prc", "price", "decimal(22,2)"),
    ("bonus_stk", "bonus_stake", "decimal(22,2)"),
    ("tot_stk", "total_stake", "string"),
    ("first_sett_at", "first_settled_at", "timestamp"),
    ("first_sett_res_payout", "first_settled_result", "string"),
    ("first_sett_by", "first_settled_by", "string"),
    ("resett_unsett_at", "resettled_unsettle_at", "string"),
    ("resett_unsett_res_payout", "resettled_unsettle_result", "string"),
    ("resett_unsett_by", "resettled_unsettle_by", "string"),
    ("resett_unsett_reason", "resettled_unsettle_reason", "string"),
    ("action", "resettled_unsettle_operation", "string"),
    ("settled_status", "settled_status", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### BetPlacedFeed

# COMMAND ----------

# BetPlacedFeed
BET_PLACED_FEED_SILVER_TABLE = "placed_bets_feed"
BET_PLACED_FEED_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("betslip_id", "betslip_id", "bigint"),
    ("bet_id", "bet_id", "bigint"),
    ("bet_type", "bet_type", "string"),
    ("placed_at", "cr_date", "timestamp"),
    ("leg_no", "leg_no", "int"),
    ("part_no", "part_no", "int"),
    ("leg_sort", "leg_sort", "string"),
    ("seln_id", "seln_id", "bigint"),
    ("seln_name", "seln_name", "string"),
    ("seln_sort", "seln_sort", "string"),
    ("mkt_id", "mkt_id", "bigint"),
    ("mkt_name", "mkt_name", "string"),
    ("mkt_sort", "mkt_sort", "string"),
    ("ev_id", "ev_id", "bigint"),
    ("ev_name", "entity_name", "string"),
    ("ev_start_time", "start_time", "timestamp"),
    ("type_id", "sb_type_id", "bigint"),
    ("type_name", "type_name", "string"),
    ("class_id", "sb_class_id", "bigint"),
    ("class_name", "class_name", "string"),
    ("sport_code", "sport_code", "string"),
    ("sport_name", "sport_name", "string"),
    ("cust_id", "cust_id", "bigint"),
    ("username", "identifier_1", "string"),
    ("ccy_code", "bet_ccy_code", "string"),
    ("lines", "num_lines", "int"),
    ("spl", "stake_per_line", "decimal(22,2)"),
    ("spl_bccy", "spl_bccy", "decimal(22,2)"),
    ("stk", "stake", "decimal(22,2)"),
    ("stk_bccy", "stake_base_ccy", "decimal(22,2)"),
    ("bonus_stk", "bonus_stake_used", "decimal(22,2)"),
    ("bonus_stk_bccy", "bonus_stake_base_ccy", "decimal(22,2)"),
    ("bonus_bal_stk", "bonus_bal_stake", "decimal(22,2)"),
    ("bonus_bal_stk_bccy", "bonus_bal_stake_bccy", "decimal(22,2)"),
    ("inplay", "is_inplay", "string"),
    ("prc_type", "prc_type", "string"),
    ("prc", "dec_prc", "decimal(22,2)"),
    ("ew_sort", "ew_sort", "string"),
    ("view_id", "view_id", "int"),
    ("channel", "channel", "string"),
    ("operator", "operator_code", "string"),
    ("managing_feed", "mng_feed", "string"),
    ("price_feeds", "prc_feeds", "string"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bonus

# COMMAND ----------

BONUS_SILVER_TABLE = "bonus"
BONUS_MAPPING = [
    # (campo_bronze, campo_silver, tipo_silver)
    ("bonus_id", "bonus_id", "bigint"),
    ("campaign_name", "campaign_name", "string"),
    ("username", "username", "string"),
    ("player_code", "Player_Code", "bigint"), 
    ("cust_ccy_code", "cust_ccy_code", "string"),
    ("operator_code", "operator_code", "string"),
    ("casino", "casino", "string"),
    ("bonus_type", "bonus_type", "string"),
    ("status", "status", "string"),
    ("bonus_status", "bonus_status", "string"),
    ("date_started_triggers", "date_started_triggers", "timestamp"),
    ("date_awarded", "date_awarded", "timestamp"),
    ("amount_awarded", "amount_awarded", "decimal(22,2)"),
    ("amount_awarded_eur", "amount_awarded_EUR", "decimal(22,2)"),
    ("token_amount_awarded", "token_amount_awarded", "decimal(22,2)"),
    ("remaining_credit", "remaining_credit", "decimal(22,2)"),
    ("remaining_credit_eur", "remaining_credit_EUR", "decimal(22,2)"),
    ("opt_in_amount", "opt_in_amount", "decimal(22,2)"),
    ("opt_in_amount_eur", "opt_in_amount_EUR", "decimal(22,2)"),
    ("opt_in_date", "opt_in_date", "timestamp"),
    ("total_wagered", "total_wagered", "decimal(22,2)"),
    ("total_wagered_eur", "total_wagered_EUR", "decimal(22,2)"),
    ("wagering_target", "wagering_target", "decimal(22,2)"),
    ("wagering_target_eur", "wagering_target_EUR", "decimal(22,2)"),
    ("contributing_bets", "contributing_bets", "string"),
    ("amount_redeemed", "amount_redeemed", "decimal(22,2)"),
    ("amount_redeemed_eur", "amount_redeemed_EUR", "decimal(22,2)"),
    ("completed_date", "completed_date", "timestamp"),
    ("amount_expired", "amount_expired", "decimal(22,2)"),
    ("amount_expired_eur", "amount_expired_EUR", "decimal(22,2)"),
    ("expiry_date", "expiry_date", "timestamp"),
    ("audit_creation_date", "audit_creation_date", "timestamp"),
    ("audit_modification_date", "audit_modification_date", "timestamp")
]


# COMMAND ----------

BONUS_STARTED_SILVER_TABLE = BONUS_SILVER_TABLE
BONUS_AWARDED_SILVER_TABLE = BONUS_SILVER_TABLE
BONUS_OPTIN_SILVER_TABLE = BONUS_SILVER_TABLE
BONUS_COMPLETED_SILVER_TABLE = BONUS_SILVER_TABLE
BONUS_EXPIRY_SILVER_TABLE = BONUS_SILVER_TABLE

# COMMAND ----------

# Nota: Las variantes de SearchBonuses comparten el mismo mapeo
BONUS_STARTED_MAPPING = BONUS_MAPPING
BONUS_AWARDED_MAPPING = BONUS_MAPPING
BONUS_OPTIN_MAPPING = BONUS_MAPPING
BONUS_COMPLETED_MAPPING = BONUS_MAPPING
BONUS_EXPIRY_MAPPING = BONUS_MAPPING
