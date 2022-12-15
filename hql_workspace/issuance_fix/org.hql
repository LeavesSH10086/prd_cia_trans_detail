--select 'CTR' as banner,
                    with main_t as (
                    select case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
                        substr(a.lms_transaction_id, 23, 28) as lms_id,
                        a.loyalty_card_num,
                        b.upc,
                        a.store_num,
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        substr(a.transaction_date, 2,6) as transdate_str,
                        --length(cast(substr(a.cashier_num,3,6) as int)) as op_num_len,
                         length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
                        rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,
                        cast(b.product_num as bigint) as product_number,
                        cast(sum(b.transaction_unit_price_amt * b.qty) / sum(b.qty)  as double) as transaction_unit_price_amt,
                        cast(sum(b.price * b.qty) / sum(qty) as double) as price,
                        cast(sum(b.cost * b.qty) / sum(qty) as double) as cost,
                        b.deal_num,
                        b.deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind,
                        trim(b.costar_invoice_num) as costar_invoice_num,
                        case when cast(trim(ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
                        sum(b.qty) as quantity,
                        sum(cast(b.transaction_unit_price_amt*b.qty as double)) as sales,

                        case when sum(cast(b.transaction_unit_price_amt*b.qty as double)) > 0 then 'P'
                                when sum(cast(b.transaction_unit_price_amt*b.qty as double)) < 0 then 'N'
                                when sum(cast(b.transaction_unit_price_amt*b.qty as double)) = 0 then 'Z'
                        else 'U' end as check_flag,
                        a.transaction_date,
                        a.transaction_time,
                        a.transmit_time,
                        a.transmit_date
                    from (
                        select
                            transmit_date,
                            transmit_time,
                            store_num,
                            record_type,
                            posting_date,
                            posting_version,
                            transaction_date,
                            transaction_time,
                            cashier_register_seq_num,
                            cashier_num,
                            federal_tax,
                            province_tax,
                            total_tender_records,
                            total_detail_records,
                            total_transaction_amt,
                            store_labour_amt,
                            shop_labour_amt,
                            coupons_issued,
                            coupons_recvd,
                            lms_transaction_id,
                            loyalty_card_num,
                            entry_method,
                            offline_ind,
                            base_points_earned,
                            bonus_points_earned,
                            credit_points_earned,
                            manual_points_adj_issued,
                            manual_points_adj_issued_ind,
                            reprocess_flag,
                            batch_ts,
                            partition_batch_ts,
                            row_number() over (partition by a.lms_transaction_id,
                                a.loyalty_card_num,
                                a.store_num,
                                a.cashier_num,
                                a.cashier_register_seq_num,
                                a.transaction_date,
                                a.transaction_time order by a.partition_batch_ts desc) as rn
                            from ctr_equity_encrypted_raw.ctr_sales_header_record a
                            where
                                 a.partition_batch_ts between {start_ts} and {end_ts}
                            and
                                trim(a.record_type) = 'H'
                            group by
                            transmit_date,
                            transmit_time,
                            store_num,
                            record_type,
                            posting_date,
                            posting_version,
                            transaction_date,
                            transaction_time,
                            cashier_register_seq_num,
                            cashier_num,
                            federal_tax,
                            province_tax,
                            total_tender_records,
                            total_detail_records,
                            total_transaction_amt,
                            store_labour_amt,
                            shop_labour_amt,
                            coupons_issued,
                            coupons_recvd,
                            lms_transaction_id,
                            loyalty_card_num,
                            entry_method,
                            offline_ind,
                            base_points_earned,
                            bonus_points_earned,
                            credit_points_earned,
                            manual_points_adj_issued,
                            manual_points_adj_issued_ind,
                            reprocess_flag,
                            batch_ts,
                            partition_batch_ts
                    )a
                    inner join ctr_equity_encrypted_raw.ctr_sales_detail_record b
                        on
                            a.store_num = b.store_num
        					and a.transaction_date = b.transaction_date
        					and a.transaction_time = b.transaction_time
        					and a.cashier_num = b.cashier_num
        					and a.cashier_register_seq_num = b.cashier_register_seq_num
        					and a.transmit_time = b.transmit_time
        					and a.transmit_date = b.transmit_date
                    Where a.partition_batch_ts between {start_ts} and {end_ts}
                        and b.partition_batch_ts between {start_ts} and {end_ts}
                        and trim(a.record_type) = 'H'
                        and trim(b.record_type) = 'D'
                        and transaction_unit_price_amt !=0
                        and a.rn = 1
                        --and b.order_cancel_ind is Null
                    group by
                        a.transaction_date,
                        a.store_num,
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        a.lms_transaction_id,
                        a.loyalty_card_num,
                        a.cashier_num,
                        b.upc,
                        b.product_num,
                        trim(b.costar_invoice_num),
                        --b.transaction_unit_price_amt,
                        --b.price,
                        --b.cost,
                        b.deal_num,
                        b.deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind,

                        a.transaction_date,
                        a.transaction_time,
                        a.transmit_time,
                        a.transmit_date),


                    stg_t as (
                    select
                    * ,
                    collect_set(check_flag) over (partition by store_num, transdate_str, transaction_time, cashier_num, cashier_register_seq_num, transmit_time, transmit_date ) as check_array
                    from main_t)

                    select
                    * ,
                    array_contains(check_array, "P") and array_contains(check_array, "N") as exchange_flag,
                    case when check_flag='N' then 0
                    else sales end as exchange_sales
                    from
                    stg_t;

hc.sql("""
                    with main_t as (
                        select
                            transmit_date,
                            transmit_time,
                            store_num,
                            record_type,
                            posting_date,
                            posting_version,
                            transaction_date,
                            transaction_time,
                            cashier_register_seq_num,
                            cashier_num,
                            federal_tax,
                            province_tax,
                            total_tender_records,
                            total_detail_records,
                            total_transaction_amt,
                            store_labour_amt,
                            shop_labour_amt,
                            coupons_issued,
                            coupons_recvd,
                            lms_transaction_id,
                            loyalty_card_num,
                            entry_method,
                            offline_ind,
                            base_points_earned,
                            bonus_points_earned,
                            credit_points_earned,
                            manual_points_adj_issued,
                            manual_points_adj_issued_ind,
                            reprocess_flag,
                            batch_ts,
                            partition_batch_ts,
                            row_number() over (partition by a.lms_transaction_id,
                                a.loyalty_card_num,
                                a.store_num,
                                a.cashier_num,
                                a.cashier_register_seq_num,
                                a.transaction_date,
                                a.transaction_time order by a.partition_batch_ts desc) as rn
                            from ctr_equity_encrypted_raw.ctr_sales_header_record a
                            where
                                 a.partition_batch_ts between {start_ts} and {end_ts}
                            and
                                trim(a.record_type) = 'H'
                            group by
                            transmit_date,
                            transmit_time,
                            store_num,
                            record_type,
                            posting_date,
                            posting_version,
                            transaction_date,
                            transaction_time,
                            cashier_register_seq_num,
                            cashier_num,
                            federal_tax,
                            province_tax,
                            total_tender_records,
                            total_detail_records,
                            total_transaction_amt,
                            store_labour_amt,
                            shop_labour_amt,
                            coupons_issued,
                            coupons_recvd,
                            lms_transaction_id,
                            loyalty_card_num,
                            entry_method,
                            offline_ind,
                            base_points_earned,
                            bonus_points_earned,
                            credit_points_earned,
                            manual_points_adj_issued,
                            manual_points_adj_issued_ind,
                            reprocess_flag,
                            batch_ts,
                            partition_batch_ts

                    ),

                    detail_list as (
                        select
                        b.store_num,
                        b.transaction_date,
                        b.transaction_time,
                        b.cashier_num,
                        b.cashier_register_seq_num,
                        b.transmit_time,
                        b.transmit_date,
                        b.order_cancel_ind,
                        trim(b.ecomm_order_id) as ecomm_order_id,
                        collect_set(trim(b.costar_invoice_num)) as costar_invoice_num

                        from ctr_equity_encrypted_raw.ctr_sales_detail_record b
                        where
                        b.partition_batch_ts between {start_ts} and {end_ts}
                        and
                        trim(b.record_type) = 'D'
                        and
                        trim(costar_invoice_num) <> ''
                        group by b.store_num,
                        b.transaction_date,
                        b.transaction_time,
                        b.cashier_num,
                        b.cashier_register_seq_num,
                        b.transmit_time,
                        b.transmit_date,
                        b.order_cancel_ind,
                        trim(b.ecomm_order_id)
                    ),

                    store as (
                        select
                        case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
                        substr(a.lms_transaction_id, 23, 28) as lms_id,
                        a.loyalty_card_num,
                        cast(null as string) as upc,
                        a.store_num,
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        substr(a.transaction_date, 2,6) as transdate_str,
                        length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
                        rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,
                        1939995 as product_number,
                        cast(store_labour_amt as double) as transaction_unit_price_amt,
                        0 as price,
                        0 as cost,
                        cast(null as string) as deal_num,
                        cast(null as string) as deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind,
                        b.costar_invoice_num,
                        case when cast(trim(b.ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
                        1 as quantity,
                        cast(store_labour_amt as double)  as sales,

                        case when cast(store_labour_amt as double) > 0 then 'P'
                        when cast(store_labour_amt as double) < 0 then 'N'
                        when cast(store_labour_amt as double) = 0 then 'Z'
                        else 'U' end as check_flag,
                        a.transaction_date,
                        a.transaction_time,
                        a.transmit_time,
                        a.transmit_date

                        from main_t as a
                        left join
                        detail_list as b
                        on
                        a.store_num = b.store_num
                        and a.transaction_date = b.transaction_date
                        and a.transaction_time = b.transaction_time
                        and a.cashier_num = b.cashier_num
                        and a.cashier_register_seq_num = b.cashier_register_seq_num
                        and a.transmit_time = b.transmit_time
                        and a.transmit_date = b.transmit_date
                        where
                        a.rn = 1
                        and
                        a.store_labour_amt > 0
                    ),

                    shop as (
                        select
                        case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
                        substr(a.lms_transaction_id, 23, 28) as lms_id,
                        a.loyalty_card_num,
                        cast(null as string) as upc,
                        a.store_num,
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        substr(a.transaction_date, 2,6) as transdate_str,
                        length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
                        rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,
                        1939997 as product_number,
                        cast(shop_labour_amt as double) as transaction_unit_price_amt,
                        0 as price,
                        0 as cost,
                        cast(null as string) as deal_num,
                        cast(null as string) as deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind,
                        b.costar_invoice_num,
                        case when cast(trim(b.ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
                        1 as quantity,
                        cast(shop_labour_amt as double)  as sales,

                        case when cast(shop_labour_amt as double)  > 0 then 'P'
                        when cast(shop_labour_amt as double)  < 0 then 'N'
                        when cast(shop_labour_amt as double)  = 0 then 'Z'
                        else 'U' end as check_flag,
                        a.transaction_date,
                        a.transaction_time,
                        a.transmit_time,
                        a.transmit_date
                        from main_t as a
                        left join
                        detail_list as b
                        on
                        a.store_num = b.store_num
                        and a.transaction_date = b.transaction_date
                        and a.transaction_time = b.transaction_time
                        and a.cashier_num = b.cashier_num
                        and a.cashier_register_seq_num = b.cashier_register_seq_num
                        and a.transmit_time = b.transmit_time
                        and a.transmit_date = b.transmit_date
                        where
                        a.rn = 1
                        and
                        a.shop_labour_amt > 0
                    ),

                    agg_t as (
                    select
                        case when cast(trim(a.store_num) as int) in {list} then 'PTY' else 'CTR' end as banner,
                        substr(a.lms_transaction_id, 23, 28) as lms_id,
                        a.loyalty_card_num,
                        b.upc,
                        a.store_num,
                        a.cashier_num,
                        a.cashier_register_seq_num,
                        substr(a.transaction_date, 2,6) as transdate_str,
                        --length(cast(substr(a.cashier_num,3,6) as int)) as op_num_len,
                         length(cast(cast(substr(a.cashier_num,3,6) as int) as string)) as op_num_len,
                        rpad(cast(cast(substr(a.cashier_num,3,6) as int) as string),10,'0') as operatorid,
                        cast(b.product_num as bigint) as product_number,
                        cast(sum(b.transaction_unit_price_amt * b.qty) / sum(b.qty)  as double) as transaction_unit_price_amt,
                        cast(sum(b.price * b.qty) / sum(qty) as double) as price,
                        cast(sum(b.cost * b.qty) / sum(qty) as double) as cost,
                        b.deal_num,
                        b.deal_year,
                        b.ecomm_order_id,
                        b.order_cancel_ind,
                        collect_set(trim(b.costar_invoice_num)) as costar_invoice_num,
                        case when cast(trim(ecomm_order_id) as bigint) > 0 then 'Y' else 'N' end as ecomm_flag,
                        sum(b.qty) as quantity,
                        sum(cast(b.transaction_unit_price_amt*b.qty as double)) as sales,

                        case when sum(cast(b.transaction_unit_price_amt*b.qty as double)) > 0 then 'P'
                        when sum(cast(b.transaction_unit_price_amt*b.qty as double)) < 0 then 'N'
                        when sum(cast(b.transaction_unit_price_amt*b.qty as double)) = 0 then 'Z'
                        else 'U' end as check_flag,
                        a.transaction_date,
                        a.transaction_time,
                        a.transmit_time,
                        a.transmit_date

                        from main_t a
                        inner join
                        ctr_equity_encrypted_raw.ctr_sales_detail_record b
                        on
                        a.store_num = b.store_num
                        and a.transaction_date = b.transaction_date
                        and a.transaction_time = b.transaction_time
                        and a.cashier_num = b.cashier_num
                        and a.cashier_register_seq_num = b.cashier_register_seq_num
                        and a.transmit_time = b.transmit_time
                        and a.transmit_date = b.transmit_date

                        Where a.partition_batch_ts between {start_ts} and {end_ts}
                            and b.partition_batch_ts between {start_ts} and {end_ts}
                            and trim(a.record_type) = 'H'
                            and trim(b.record_type) = 'D'
                            and transaction_unit_price_amt !=0
                            and a.rn = 1
                            --and b.order_cancel_ind is Null
                        group by
                            a.transaction_date,
                            a.store_num,
                            a.cashier_num,
                            a.cashier_register_seq_num,
                            a.lms_transaction_id,
                            a.loyalty_card_num,
                            a.cashier_num,
                            b.upc,
                            b.product_num,
                            b.deal_num,
                            b.deal_year,
                            b.ecomm_order_id,
                            b.order_cancel_ind,

                            a.transaction_date,
                            a.transaction_time,
                            a.transmit_time,
                            a.transmit_date
                    ),

                    union_t as (
                    select
                        banner,
                        lms_id,
                        loyalty_card_num,
                        upc,
                        store_num,
                        cashier_num,
                        cashier_register_seq_num,
                        transdate_str,
                        op_num_len,
                        operatorid,
                        product_number,
                        transaction_unit_price_amt,
                        price,
                        cost,
                        deal_num,
                        deal_year,
                        ecomm_order_id,
                        order_cancel_ind,
                        costar_invoice_num,
                        ecomm_flag,
                        quantity,
                        sales,
                        check_flag,
                        transaction_date,
                        transaction_time,
                        transmit_time,
                        transmit_date
                        from
                        agg_t

                        union all

                        select
                        banner,
                        lms_id,
                        loyalty_card_num,
                        upc,
                        store_num,
                        cashier_num,
                        cashier_register_seq_num,
                        transdate_str,
                        op_num_len,
                        operatorid,
                        product_number,
                        transaction_unit_price_amt,
                        price,
                        cost,
                        deal_num,
                        deal_year,
                        ecomm_order_id,
                        order_cancel_ind,
                        costar_invoice_num,
                        ecomm_flag,
                        quantity,
                        sales,
                        check_flag,
                        transaction_date,
                        transaction_time,
                        transmit_time,
                        transmit_date
                        from
                        store

                        union all

                        select
                        banner,
                        lms_id,
                        loyalty_card_num,
                        upc,
                        store_num,
                        cashier_num,
                        cashier_register_seq_num,
                        transdate_str,
                        op_num_len,
                        operatorid,
                        product_number,
                        transaction_unit_price_amt,
                        price,
                        cost,
                        deal_num,
                        deal_year,
                        ecomm_order_id,
                        order_cancel_ind,
                        costar_invoice_num,
                        ecomm_flag,
                        quantity,
                        sales,
                        check_flag,
                        transaction_date,
                        transaction_time,
                        transmit_time,
                        transmit_date
                        from
                        shop

                    ),


                    stg_t as (
                    select
                    * ,
                    collect_set(check_flag) over
                        (partition by store_num, transdate_str, transaction_time, cashier_num, cashier_register_seq_num, transmit_time, transmit_date ) as check_array
                    from union_t)

                    select
                    * ,
                    array_contains(check_array, "P") and array_contains(check_array, "N") as exchange_flag,
                    case when check_flag='N' then 0
                    else sales end as exchange_sales
                    from
                    stg_t
                     """.format(start_ts=start_ts, end_ts=end_ts, list=self.party_city_store))

