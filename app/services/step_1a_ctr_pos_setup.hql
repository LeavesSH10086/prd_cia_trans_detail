----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1a_ctr_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar LAST_BATCH_DT=2023-12-05 --hivevar NEW_BATCH_DT=2023-12-12 --hivevar ENV=qat
----------------------------------------------------------------------------------

-- drop table if exists ${BW}.${ENV}_ctr_pos_detail;
drop table if exists bw_customer_analytics2.hz_epcl_ctr_pos_detail;

-- create table ${BW}.${ENV}_ctr_pos_detail as
create table bw_customer_analytics2.hz_epcl_ctr_pos_detail as

with main_t as (
    select
    store_num,
    posting_date,
    posting_version,
    transaction_date,
    transaction_tm,

    cash_register_seq_num,
    cashier_num,

    federal_tax_amt,
    provincial_tax_amt,
    total_tender_records,
    total_detail_records,
    total_transaction_amt,
    store_labour_amt,
    shop_labour_amt,

    coupons_out_amt, -- coupons_issued,
    coupons_in_amt,-- coupons_recvd,

    lms_transaction_id,
    pos_transaction_id,
    loyalty_card_num,
    entry_method,
    offline_ind,
    base_points_earned,
    bonus_points_earned,
    credit_points_earned,
    manual_points_adj_issued,
    manual_points_adj_issued_ind,
    raw_batch_ts,
    concat (date_format(raw_batch_ts,'yyyyMMdd'), date_format(raw_batch_ts,'HHmmss')) as partition_batch_ts,
    row_number() over (partition by a.lms_transaction_id,
    a.loyalty_card_num,
    a.store_num,
    a.cashier_num,
    a.cash_register_seq_num,
    a.transaction_date,
    a.transaction_tm
    order by concat (date_format(raw_batch_ts,'yyyyMMdd'), date_format(raw_batch_ts,'HHmmss')) desc)
    as rn

    from eim_encrypted.base_ctr_sales_fct a
    where transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'

    group by
    store_num,
    posting_date,
    posting_version,
    transaction_date,
    transaction_tm,
    cash_register_seq_num,
    cashier_num,
    federal_tax_amt,
    provincial_tax_amt,
    total_tender_records,
    total_detail_records,
    total_transaction_amt,
    store_labour_amt,
    shop_labour_amt,

    coupons_out_amt, -- coupons_issued,
    coupons_in_amt,-- coupons_recvd,

    lms_transaction_id,
    pos_transaction_id,
    loyalty_card_num,
    entry_method,
    offline_ind,
    base_points_earned,
    bonus_points_earned,
    credit_points_earned,
    manual_points_adj_issued,
    manual_points_adj_issued_ind,
    raw_batch_ts,
    concat (date_format(raw_batch_ts,'yyyyMMdd'), date_format(raw_batch_ts,'HHmmss'))
),

detail_list as (

    select
    b.store_num,
    b.transaction_date,
    b.transaction_tm,
    b.cashier_num,
    b.cash_register_seq_num,
    b.ecomm_order_cancellation_ind,
    trim(b.ecomm_order_id) as ecomm_order_id,
--     b.receipt_product_num,
    collect_set(trim(b.automotive_invoice_num)) as costar_invoice_num

    from eim_encrypted.base_ctr_sales_item_fct b
    where transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    and trim(automotive_invoice_num) <> ''
    group by b.store_num,
    b.transaction_date,
    b.transaction_tm,
    b.cashier_num,
    b.cash_register_seq_num,
    b.ecomm_order_cancellation_ind,
    trim(b.ecomm_order_id)
),

store as (
     select distinct
    -- case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
    a.lms_transaction_id as lms_id,
    a.pos_transaction_id,
    a.loyalty_card_num,
    cast(null as string) as upc,
    a.store_num,
    a.cashier_num,
    a.cash_register_seq_num,

    substr(regexp_replace(a.transaction_date,'-',''),1,10) as transdate_str,
    length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
    rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,

    1939995 as product_number,

    cast(store_labour_amt as double) as transaction_unit_price_amt,
    0 as price,
    0 as cost,
    cast(null as string) as deal_num,
    cast(null as string) as deal_year,
    cast(null as string) as national_deal_num,
    cast(null as string) as national_deal_year,
    b.ecomm_order_id,
    b.ecomm_order_cancellation_ind,

    b.costar_invoice_num,
    case when cast(trim(b.ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
    1 as quantity,
    cast(store_labour_amt as double)  as sales,

    case
    when cast(store_labour_amt as double) > 0 then 'P'
    when cast(store_labour_amt as double) < 0 then 'N'
    when cast(store_labour_amt as double) = 0 then 'Z'
    else 'U' end as check_flag,

    a.transaction_date,
    a.transaction_tm

    from main_t as a
    left join
    detail_list as b
    on

    a.store_num = b.store_num
    and a.transaction_date = b.transaction_date
    and a.transaction_tm = b.transaction_tm
    and a.cashier_num = b.cashier_num
    and a.cash_register_seq_num = b.cash_register_seq_num

    where
    a.rn = 1
    and
    a.store_labour_amt > 0
),

shop as (
    select distinct
    -- case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
    a.lms_transaction_id as lms_id,
    a.pos_transaction_id,
    a.loyalty_card_num,
    cast(null as string) as upc,
    a.store_num,
    a.cashier_num,
    a.cash_register_seq_num,

    substr(regexp_replace(a.transaction_date,'-',''),1,10) as transdate_str,
    length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
    rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,

    1939997 as product_number,
    cast(shop_labour_amt as double) as transaction_unit_price_amt,
    0 as price,
    0 as cost,
    cast(null as string) as deal_num,
    cast(null as string) as deal_year,
    cast(null as string) as national_deal_num,
    cast(null as string) as national_deal_year,
    b.ecomm_order_id,
    b.ecomm_order_cancellation_ind, -- b.order_cancel_ind,
    b.costar_invoice_num,

    case when cast(trim(b.ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
    1 as quantity,
    cast(shop_labour_amt as double)  as sales,

    case
    when cast(shop_labour_amt as double)  > 0 then 'P'
    when cast(shop_labour_amt as double)  < 0 then 'N'
    when cast(shop_labour_amt as double)  = 0 then 'Z'
    else 'U' end as check_flag,

    a.transaction_date,
    a.transaction_tm

    from main_t as a
    left join
    detail_list as b
    on
    a.store_num = b.store_num
    and a.transaction_date = b.transaction_date
    and a.transaction_tm = b.transaction_tm
    and a.cashier_num = b.cashier_num
    and a.cash_register_seq_num = b.cash_register_seq_num

    where
    a.rn = 1
    and
    a.shop_labour_amt > 0
),

agg_t as (
    select
    a.lms_transaction_id as lms_id,
    a.pos_transaction_id,
    a.loyalty_card_num,
    b.upc_num,
    a.store_num,
    a.cashier_num,
    a.cash_register_seq_num,

    substr(regexp_replace(a.transaction_date,'-',''),1,10) as transdate_str,
    length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
    rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,

    cast(b.receipt_product_num as bigint) as product_number,

    cast(sum(b.item_actual_selling_price_amt * b.qty) / sum(b.qty)  as double) as transaction_unit_price_amt,
    cast(sum(b.active_consumer_price_amt  * b.qty) / sum(qty) as double) as price,
    cast(sum(b.active_dealer_cost_amt  * b.qty) / sum(qty) as double) as cost,
    b.store_assigned_deal_num as deal_num,
    b.store_assigned_deal_year_num as deal_year,
    b.deal_num as national_deal_num,
    b.deal_year as national_deal_year,
    b.ecomm_order_id,
    b.ecomm_order_cancellation_ind,

    collect_set(trim(b.automotive_invoice_num)) as costar_invoice_num,
    case when cast(trim(ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
    sum(b.qty) as quantity,
    sum(cast(b.item_actual_selling_price_amt * b.qty as double)) as sales,

    case when b.receipt_product_num in ('8980000', '8980001') then 'N'
    when sum(cast(b.item_actual_selling_price_amt * b.qty as double)) > 0 then 'P'
    when sum(cast(b.item_actual_selling_price_amt * b.qty as double)) < 0 then 'N'
    when sum(cast(b.item_actual_selling_price_amt * b.qty as double)) = 0 then 'Z'
    else 'U' end as check_flag,

    a.transaction_date,
    a.transaction_tm

    from main_t a
    inner join

    (
    select
    b.transaction_date,
    b.store_num,
    b.cashier_num,
    b.cash_register_seq_num,
    b.transaction_tm,b.item_actual_selling_price_amt,
    b.store_assigned_deal_num, b.store_assigned_deal_year_num, b.deal_num, b.deal_year,
    b.ecomm_order_id,
    b.ecomm_order_cancellation_ind,automotive_invoice_num,b.upc_num,
    b.receipt_product_num,
    b.active_consumer_price_amt,b.active_dealer_cost_amt,
    case
    when item_transaction_qty > 0 then sum(item_transaction_qty)
    when item_return_qty < 0 then sum(item_return_qty)
    else 0 end as qty,

    case when item_transaction_qty > 0 then
    sum(cast(b.item_actual_selling_price_amt * b.item_transaction_qty as double))
    when item_return_qty < 0 then
    sum(cast(b.item_actual_selling_price_amt * b.item_return_qty as double))
    else 0 end as sales

    from
    eim_encrypted.base_ctr_sales_item_fct b
    where b.transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    group by
        b.transaction_date,
        b.store_num,
        b.cashier_num,
        b.cash_register_seq_num,
        b.transaction_tm,
        b.store_assigned_deal_num, b.store_assigned_deal_year_num, b.deal_num, b.deal_year,
        b.ecomm_order_id,b.upc_num,
        b.ecomm_order_cancellation_ind,automotive_invoice_num,b.receipt_product_num,b.active_consumer_price_amt,b.active_dealer_cost_amt,
        b.item_transaction_qty,b.item_return_qty,b.item_actual_selling_price_amt
    ) b

    on  a.store_num = b.store_num
    and a.transaction_date = b.transaction_date
    and a.transaction_tm = b.transaction_tm
    and a.cashier_num = b.cashier_num
    and a.cash_register_seq_num = b.cash_register_seq_num

    where a.transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    and b.transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
    and b.item_actual_selling_price_amt !=0
    and a.rn = 1

    group by
    a.transaction_date,
    a.store_num,
    a.cashier_num,
    a.cash_register_seq_num,
    a.lms_transaction_id,
    a.pos_transaction_id,
    a.loyalty_card_num,
    a.cashier_num,
    b.upc_num,
    b.receipt_product_num,
    b.store_assigned_deal_num,
    b.store_assigned_deal_year_num,
    b.deal_num,
    b.deal_year,
    b.ecomm_order_id,
    b.ecomm_order_cancellation_ind,
    a.transaction_date,
    a.transaction_tm
),

union_t as (

    (
        select
        -- banner,
        lms_id,
        pos_transaction_id,
        loyalty_card_num,
        upc_num as upc,
        store_num,
        cashier_num,
        cash_register_seq_num,
        transdate_str,
        op_num_len,
        operatorid,
        product_number,
        transaction_unit_price_amt,
        price,
        cost,
        deal_num,
        deal_year,
        national_deal_num,
        national_deal_year,
        ecomm_order_id,
        ecomm_order_cancellation_ind,

        costar_invoice_num,
        ecomm_flag,
        quantity,
        sales,
        check_flag,
        transaction_date,
        transaction_tm

        from
        agg_t
    )

    union all
    (
        select
        -- banner,
        lms_id,
        pos_transaction_id,
        loyalty_card_num,
        upc,
        store_num,
        cashier_num,
        cash_register_seq_num,
        transdate_str,
        op_num_len,
        operatorid,
        product_number,
        transaction_unit_price_amt,
        price,
        cost,
        deal_num,
        deal_year,
        national_deal_num,
        national_deal_year,
        ecomm_order_id,

        ecomm_order_cancellation_ind,

        costar_invoice_num,
        ecomm_flag,
        quantity,
        sales,
        check_flag,
        transaction_date,
        transaction_tm

        from
        store
    )

    union all
    (
        select
        lms_id,
        pos_transaction_id,
        loyalty_card_num,
        upc,
        store_num,
        cashier_num,
        cash_register_seq_num,
        transdate_str,
        op_num_len,
        operatorid,
        product_number,
        transaction_unit_price_amt,
        price,
        cost,
        deal_num,
        deal_year,
        national_deal_num,
        national_deal_year,
        ecomm_order_id,

        ecomm_order_cancellation_ind,

        costar_invoice_num,
        ecomm_flag,
        quantity,
        sales,
        check_flag,
        transaction_date,
        transaction_tm

        from
        shop
    )

),

stg_t as (
    select
    lms_id,
    pos_transaction_id,
    loyalty_card_num,
    upc,
    store_num,
    cashier_num,
    cash_register_seq_num,
    transdate_str,
    op_num_len,
    operatorid,
    product_number,
    transaction_unit_price_amt,
    price,
    cost,
    deal_num,
    deal_year,
    national_deal_num,
    national_deal_year,
    ecomm_order_id,
    ecomm_order_cancellation_ind as order_cancel_ind,
    costar_invoice_num,
    ecomm_flag,
    quantity,
    sales,
    check_flag,
    transaction_date,
    transaction_tm,
    collect_set(check_flag) over
    (partition by store_num, transdate_str, transaction_tm, cashier_num, cash_register_seq_num) as check_array
    from union_t
)


select
lms_id,
pos_transaction_id,
loyalty_card_num,
upc,
lpad(store_num,5,'0') as store_num,
cashier_num,
cash_register_seq_num as cashier_register_seq_num,
transdate_str,
op_num_len,
operatorid,
product_number,
transaction_unit_price_amt,
price,
cost,
deal_num,
deal_year,
national_deal_num,
national_deal_year,
ecomm_order_id,
order_cancel_ind,
costar_invoice_num,
ecomm_flag,
quantity,
sales,
check_flag,
transaction_date,
transaction_tm as transaction_time,
check_array,
array_contains(check_array, "P") and array_contains(check_array, "N") as exchange_flag,
case when check_flag='N' then 0
else sales end as exchange_sales
from stg_t;


--------------------gift card and coupon--------------------
-- drop table if exists ${BW}.${ENV}_ctr_gift_redeem_details;
drop table if exists bw_customer_analytics2.hz_epcl_ctr_gift_redeem_details;

-- create table ${BW}.${ENV}_ctr_gift_redeem_details as
create table bw_customer_analytics2.hz_epcl_ctr_gift_redeem_details as

select
    pos_transaction_id,
    "Y" as gift_card_redeem_flag,
    collect_set (
        map(
            "amount_spent", cast(tender_amt as string)
            )
        ) as gift_card_redeem_details
from eim_encrypted.base_ctr_sales_tender_fct
where transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
and tender_type_desc = "GIFT/PROMO CARD REDEMPTIONS"
group by pos_transaction_id
;


drop table if exists ${BW}.${ENV}_ctr_gift_purchase_details;

create table ${BW}.${ENV}_ctr_gift_purchase_details as

select pos_transaction_id,
    collect_set (
        map(
            "gift_card_pid", cast(b.product_number as string),
            "quantity", cast(b.qty as string),
            "gift_card_fineline_nm", cast(c.fineline_nm as string),
            "gift_card_short_desc", cast(c.ctr_product_en_short_desc as string)
            )
        ) as gift_card_purchase_details
from
    (
        select
        a.pos_transaction_id,
        a.product_number,
        sum(a.qty) as qty
    from (
        select
            pos_transaction_id,
            cast(receipt_product_num as bigint) as product_number,
            case
                when item_transaction_qty > 0 then item_transaction_qty
                when item_return_qty < 0 then item_return_qty
                else 0
            end as qty
            from eim_encrypted.base_ctr_sales_item_fct
            where transaction_date between '${LAST_BATCH_DT}' and '${NEW_BATCH_DT}'
        ) a
    group by
        a.pos_transaction_id,
        a.product_number
    ) b

inner join

    (
        select
            distinct cast(product_num as bigint) as product_number,
                     upper(fineline_nm) as fineline_nm,
                     upper(ctr_product_en_short_desc) as ctr_product_en_short_desc
        from eim_unencrypted.base_ctr_product_current_dim
        where merch_division_cd = "NM"
            and upper(fineline_nm) like "%GIFT CARDS%"
            and upper(ctr_product_en_short_desc) not like "%ACTIVATION%"
            and product_num_source_cd in ('IMS','MDM')
    ) c
on b.product_number = c.product_number
group by b.pos_transaction_id
;


drop table if exists ${BW}.${ENV}_ctr_coupon_details;

create table ${BW}.${ENV}_ctr_coupon_details (
    pos_transaction_id string,
    coupon_flag string,
    coupon_details array<map<string,string>>
);