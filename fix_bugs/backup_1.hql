--select 'CTR' as banner,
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
                        sum(cast(b.transaction_unit_price_amt*b.qty as double)) as sales
                    from (
                    select
                        store_num,
                        lms_transaction_id,
                        loyalty_card_num,

                        cashier_num,
                        cashier_register_seq_num,
                        transaction_date,
                        transaction_time

                    from
                    ctr_equity_encrypted_raw.ctr_sales_header_record
                    Where
                    partition_batch_ts between {start_ts} and {end_ts}
                    and trim(record_type) = 'H'
                    group by
                        store_num,
                        lms_transaction_id,
                        loyalty_card_num,

                        cashier_num,
                        cashier_register_seq_num,
                        transaction_date,
                        transaction_time
                    ) as a
                    inner join (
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
                        product_num,
                        upc,
                        qty,
                        transaction_unit_price_amt,
                        price,
                        price_type,
                        cost,
                        cost_type,
                        deal_num,
                        deal_year,
                        deal_origin,
                        gift_registry,
                        costar_invoice_num,
                        original_product_num,
                        ecomm_order_id,
                        order_cancel_ind,
                        reprocess_flag
                        from
                        ctr_equity_encrypted_raw.ctr_sales_detail_record
                        Where
                        partition_batch_ts between {start_ts} and {end_ts}
                        and trim(record_type) = 'D'
                        and transaction_unit_price_amt !=0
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
                        product_num,
                        upc,
                        qty,
                        transaction_unit_price_amt,
                        price,
                        price_type,
                        cost,
                        cost_type,
                        deal_num,
                        deal_year,
                        deal_origin,
                        gift_registry,
                        costar_invoice_num,
                        original_product_num,
                        ecomm_order_id,
                        order_cancel_ind,
                        reprocess_flag

                    ) as b
                    on a.transaction_date = b.transaction_date
                    and a.store_num = b.store_num
                    and a.transaction_time = b.transaction_time
                    and a.cashier_num = b.cashier_num
                    and a.cashier_register_seq_num = b.cashier_register_seq_num
                    --Where a.partition_batch_ts between {start_ts} and {end_ts}
                    --    and b.partition_batch_ts between {start_ts} and {end_ts}
                    --    and trim(a.record_type) = 'H'
                    --    and trim(b.record_type) = 'D'
                    --    and transaction_unit_price_amt !=0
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
                        b.order_cancel_ind