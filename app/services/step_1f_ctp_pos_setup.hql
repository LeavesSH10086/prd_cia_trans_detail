----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/yanwy.weiran//projects/qat_lctp/prd_cia_trans_detail/app/services/step_1f_ctp_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=20231205000000 --hivevar NEW_BATCH_TS=20231212000000 --hivevar ENV=qat
----------------------------------------------------------------------------------

drop table if exists ${BW}.${ENV}_ctp_pos_detail;

create table ${BW}.${ENV}_ctp_pos_detail
as
with
    ctp_store as (
    select * from (
        select distinct store_num as storenum, store_name, state_province as store_province, city as store_city,
            store_status, postal_code as store_postal_code, FSA as store_fsa,
            ROW_NUMBER() OVER (PARTITION BY store_num ORDER BY store_num, store_status desc)
             as rownumber
    from bw_customer_analytics2.prd_store_lookup
    where sbu_cd = 'CTP'
    ) s
    where rownumber = 1
    ),

ctp_summary_prev as (
                select lms_transaction_id,
                        p_banner,
                        banner,
                        p_trans_monthid,
                        transaction_date,
                        transaction_time,
                        ecomm_flag,
                        ecomm_order_id,
                        sequence,
                        file_creation_date,
                        auth_num,
                        ctfs_sequence_number,
                        store_num, --station_id
                        cashier_id,--shift_number
                        register_num,-- terminal_number
                        prepay_status
                from (
                        select
                               case when length(lms_transaction_id) > 18 then lms_transaction_id
                                    else concat('CTP',
                                        lpad(cast(store_num as string),5,'0'),
                                        pos_str,
                                        '20', substr(cast(transaction_end_time as string), 1,12),
                                        coalesce(cast(ctp_loyalty_sequence_number as string), cast(sequence as string)),
                                        cashier_id)
                                    end as lms_transaction_id,
                               p_banner,
                               p_banner as banner,
                               p_trans_monthid,
                               transaction_date,
                               substr(transaction_end_time, 7, 6) as transaction_time,
                               'N' as ecomm_flag,
                               cast(Null as string) as ecomm_order_id,
                               sequence,
                               file_creation_date,
                               auth_num,
                               ctfs_sequence_number,
                               store_num, --station_id
                               cashier_id,--shift_number
                               register_num, -- terminal_number,
                               prepay_status
                         from (
                                 select sequence,
                                         substr(cast(file_creation_date as string), 1, 8) as file_creation_date,
                                         trim(ctp_loyalty_earn_transaction_message_id) as lms_transaction_id,
                                         case when cast(regexp_replace(station_id, '[^0-9]', '') as bigint) = 2100 then 'HUS'
                                            else 'CTP' end as p_banner,
                                         floor(BT_Local_Trans_Date/100) as p_trans_monthid,
                                         from_unixtime(unix_timestamp(cast(BT_Local_Trans_Date as string) ,'yyyyMMdd'),
                                                       'yyyy-MM-dd')as transaction_date,
                                         case when pay_point_number is null
                                                then concat('05', lpad(cast(terminal_number as string), 2, '0'))
                                              else concat('06', lpad(cast(pay_point_number as string), 2, '0'))
                                          end as pos_str,
                                         trim(auth_num) as auth_num,
                                         transaction_end_time,
                                         ctfs_sequence_number,
                                         ctp_loyalty_sequence_number,
                                         cast(regexp_replace(station_id, '[^0-9]', '') as bigint) as store_num,
                                         shift_number as cashier_id,
                                         terminal_number as register_num,
                                         prepay_status
                                         --max(amended_trn_sequence) over ( partition by ctp_loyalty_earn_transaction_message_id,  station_id, shift_number, file_creation_date, terminal_number, bt_local_trans_date, bt_local_trans_time)  as max_amended_trn_sequence,
                                         --max(number_of_times_printed) over ( partition by ctp_loyalty_earn_transaction_message_id,  station_id, shift_number, file_creation_date, terminal_number, bt_local_trans_date, bt_local_trans_time)  as max_number_of_times_printed,
                                         --number_of_times_printed,
                                         --amended_trn_sequence
                                  from
                                       (
                                       select distinct * from ctp_bulloch_encrypted_raw.bt9000_transactions
                                       where partition_batch_ts >= ${BATCH_START_TS}
                                           and linked_with_for_transaction_void is null
                                           and Have_Completed_Transaction = 1
                                           and voided_transaction is null
                                        ) as b
                                   ) a
                            --where ((max_amended_trn_sequence =  amended_trn_sequence) or  max_amended_trn_sequence is Null)
                            --and   ((max_number_of_times_printed =  number_of_times_printed) or  max_number_of_times_printed is Null)
                     ) a
                        --where transaction_date between '2022-01-01' and '2022-12-31'
                ),

ctp_summary as (
                select * from (
                            select
                                  *,
                                  row_number() over (
                                            partition by store_num, sequence, cashier_id, transaction_date
                                            order by file_creation_date desc
                                          ) as rn
                            from ctp_summary_prev
                        ) ranked
                where rn = 1
),

ctp_gas as (
            select sequence,
                    cast(regexp_replace(station_id, '[^0-9]', '') as bigint) as store_num,
                        shift_number as cashier_id,
                        pump as register_num,
                        substr(cast(file_creation_date as string), 1, 8) as file_creation_date,
                        cast(Null as bigint) as upc,
                        case when pos_grade = 2 then 9000012
                             when pos_grade = 3 then 9000020
                             when pos_grade = 4 then 9000004
                             when pos_grade = 5 then 9000054
                             when pos_grade = 1 then 0 end as product_num,
                        deal_number as deal_num,
                        cast(Null as string) as deal_year,
                        cast(sum(total) / sum(litres)  as double) as transaction_unit_price_amt,
                        cast((sum(coalesce(unmodified_total, 0)) / sum(litres)) as double) as price,
                        cast(Null as double) as cost,
                        'N' as ecomm_flag,
                        sum(litres) as quantity,
                        sum(total) as sales_weight,
                        sum(total - coalesce(hst,  coalesce(gst, 0) + coalesce(pst, 0), 0)) as sales,
                        'Y' as gas_flag
            from
                 (
                    select  distinct
                                station_id,
                                shift_number,
                                file_creation_date,
                                sequence,
                                pump,
                                hose,
                                grade,
                                back_office_grade,
                                pos_grade,
                                service_type,
                                english_description,
                                french_description,
                                deal_number,
                                reason_code,
                                prepay_status,
                                sale_type,
                                start_of_prepay,
                                virtual_pump,
                                gasoline_coupons,
                                prepay_amount,
                                unmodified_total,
                                litres,
                                unmodified_price ,
                                price ,
                                total,
                                hst,
                                gst,
                                pst
                    from
                        ctp_bulloch_encrypted_raw.bt9000_tran_gas
                    where partition_batch_ts >=${BATCH_START_TS}
                        and total is not Null
                        and total  > 0
                        and ((reason_code != 11) or (reason_code is null))
                        and sale_type in ('S', 'C', 'D')
                    ) as i
            group by
                sequence,
                station_id,
                shift_number,
                pump,
                substr(cast(file_creation_date as string), 1, 8),
                pos_grade,
                deal_number
),

ctp_item as (
            select sequence,
                    cast(regexp_replace(station_id, '[^0-9]', '') as bigint) as store_num,
                        shift_number as cashier_id,
                        cast(Null as bigint) as register_num,
                        substr(cast(file_creation_date as string), 1, 8) as file_creation_date,
                        upc,
                        item_number as product_num,
                        cast(Null as string) as deal_num,
                        cast(Null as string) as deal_year,
                        cast(sum(total_without_tax) / sum(coalesce(quantity, item_quantity))  as double) as transaction_unit_price_amt,
                        cast(sum(coalesce(unmodified_price, 0)) / sum(coalesce(quantity, item_quantity)) as double) as price,
                        cast(Null as double) as cost,
                        'N' as ecomm_flag,
                        sum(coalesce(quantity, item_quantity)) as quantity,
                        sum(total_without_tax) as sales_weight,
                        sum(total_without_tax) as sales,
                        'N' as gas_flag
            from
                (
                    select  * from
                    ctp_bulloch_encrypted_raw.bt9000_tran_item
                    where partition_batch_ts >= ${BATCH_START_TS}
                        and ((item_void != 1 ) or (item_void is null))
                        and total_without_tax is not Null
                        and price is not null
                        and ((reason_code != 11) or (reason_code is null))
                    ) i
            group by
                sequence,
                station_id,
                upc,
                shift_number,
                substr(cast(file_creation_date as string), 1, 8),
                item_number
),

ctp_gas_item as (
                            select * from ctp_gas
                            union all
                            select * from ctp_item
            ),

ctp_sum_gas_item as (
                    select
                            ctp_summary.banner,
                            ctp_summary.p_banner,
                            ctp_summary.store_num,
                            ctp_summary.sequence as pos_transaction_id,
                            ctp_summary.register_num,
                            ctp_summary.transaction_date,
                            ctp_summary.ecomm_flag,
                            ctp_summary.ecomm_order_id,
                            ctp_gas_item.product_num,
                            ctp_summary.p_trans_monthid,
                            ctp_summary.lms_transaction_id,
                            ctp_summary.auth_num,
                            ctp_summary.ctfs_sequence_number,
                            ctp_summary.prepay_status,
                            'N/A' as order_cancel_ind,
                            sum(ctp_gas_item.quantity) as quantity,
                            ctp_gas_item.price,
                            sum(ctp_gas_item.sales_weight) as sales_weight,
                            sum(ctp_gas_item.sales) as sales,
                            ctp_gas_item.cost,
                            ctp_gas_item.gas_flag,
                            ctp_gas_item.deal_num,
                            ctp_gas_item.deal_year,
                            ctp_gas_item.transaction_unit_price_amt
                    from ctp_summary
                    left join
                    ctp_gas_item
                    on ctp_summary.sequence = ctp_gas_item.sequence
                    and ctp_summary.store_num = ctp_gas_item.store_num
                    and ctp_summary.cashier_id = ctp_gas_item.cashier_id
                    and ctp_summary.file_creation_date = ctp_gas_item.file_creation_date
                    group by
                            ctp_summary.banner,
                            ctp_summary.p_banner,
                            ctp_summary.store_num,
                            ctp_summary.sequence,
                            ctp_summary.register_num,
                            ctp_summary.transaction_date,
                            ctp_summary.ecomm_flag,
                            ctp_summary.ecomm_order_id,
                            ctp_gas_item.product_num,
                            ctp_summary.p_trans_monthid,
                            ctp_summary.lms_transaction_id,
                            ctp_summary.auth_num,
                            ctp_summary.ctfs_sequence_number,
                            ctp_summary.prepay_status,
                            ctp_gas_item.price,
                            ctp_gas_item.cost,
                            ctp_gas_item.gas_flag,
                            ctp_gas_item.deal_num,
                            ctp_gas_item.deal_year,
                            ctp_gas_item.transaction_unit_price_amt
),

ctp_pos_detail as (
                select  ctp_sum_gas_item.*,
                        ctp_store.store_name,
                        ctp_store.store_province,
                        ctp_store.store_city,
                        ctp_store.store_status,
                        ctp_store.store_postal_code,
                        ctp_store.store_fsa
                from ctp_sum_gas_item
                left join
                ctp_store
                on ctp_sum_gas_item.store_num = ctp_store.storenum
                where (ctp_sum_gas_item.prepay_status is NULL or ctp_sum_gas_item.prepay_status != 'Prepay Auth')
)

select * from ctp_pos_detail
