drop table ${BW}.prd_d_tmp_pos_total_marks ;

create table ${BW}.prd_d_tmp_pos_total_marks as
           select
                'MRK' as banner,
                'MRK' as p_banner,
                cast(a.prd_lvl_child as string) as product_id,
                case when b.org_lvl_number = 344 then '6344'
                    else lpad(cast(b.org_lvl_number as string), 4, '0') end as store_num,
                to_date(substring(a.tran_datim, 1, 10)) as transaction_date, -- this is in MST or sales_date
                cast(a.tran_num as bigint) as pos_transaction_id,
                cast(a.register_num as int) as register_num,
                cast(a.cashier_num as string) as cashier_num,
                cast(a.tran_seq_num as int) as tran_seq_num,
                sum(cast(a.item_qty as int)) as quantity,
                cast(sum(a.price * a.item_qty) / sum(a.item_qty) as double) as price,
                cast(((sum((a.price - coalesce(a.mrkdown_amt, 0)) * a.item_qty))
                       / sum(a.item_qty)) as double)  as transaction_unit_price_amt,
                -- case when a.mrkdown_amt is null then sum(cast(a.extended_retail as double)) ------------------
                --    else sum(cast((a.extended_retail - a.mrkdown_amt) as double)) end as sales, --------------------
                sum(cast((a.extended_retail - coalesce(a.mrkdown_amt, 0)) as double)) as sales,
                'NA' as order_cancel_ind,
                trim(h.header_trk_num) as ecomm_order_id
            from
                (select * ,
                    MAX(partition_batch_ts) OVER
                        (PARTITION BY ORG_LVL_CHILD,
                                    PRD_LVL_CHILD,
                                    REGISTER_NUM,
                                    SALES_DATE,
                                    TRAN_CODE_TECH_KEY,
                                    TRAN_DATIM,
                                    TRAN_NUM,
                                    TRAN_SEQ_NUM,
                                    TRAN_STATUS ) as max_partition_batch_ts
                 from marks_pmm_encrypted_raw.cshdy2ee)  a,
                (select b.org_lvl_child, b.org_lvl_number
                 from (select distinct org_lvl_child,
                                 org_lvl_number,
                                 max(partition_batch_ts)  OVER (PARTITION BY org_lvl_child) as max_pdate,
                                 partition_batch_ts
                         from  marks_pmm_unencrypted_raw.orgmstee -- replace with current_store_dim from BV
                         where org_is_store = 'T'
                         and mdr_lgcl_delete_flg in ('I', 'U')) b
                 where max_pdate = partition_batch_ts
                 ) b,
                (select distinct org_lvl_child,
                                 -- case when tran_status <=1 then 'N' else 'Y' end as void_flag,
                                 header_trk_num,
                                 tran_num,
                                 date_format(tran_datim, 'yyyyMMdd') as trandate
                 from marks_pmm_encrypted_raw.cshdy1ee
                 where tran_status <=1
                 ) h
            where a.org_lvl_child = b.org_lvl_child
                and a.org_lvl_child = h.org_lvl_child
                and b.org_lvl_child = h.org_lvl_child
                and a.tran_num = h.tran_num
                and date_format(a.tran_datim, 'yyyyMMdd') = h.trandate
                and a.partition_batch_ts >= ${BATCH_START_TS} and a.partition_batch_ts < ${NEW_BATCH_TS}
                and a.price is not null
                and a.tran_status <=1
                and (a.err_status is Null or a.err_status = 0)
                and ( a.max_partition_batch_ts = a.partition_batch_ts or a.max_partition_batch_ts is Null)
                and a.mdr_lgcl_delete_flg in ('I', 'U')
            group by a.prd_lvl_child,
            b.org_lvl_number,
            substring(a.tran_datim, 1, 10),
            a.tran_num,
            a.register_num,
            a.cashier_num,
            a.tran_seq_num,
            -- a.price,
            -- a.mrkdown_amt,
            trim(h.header_trk_num)
            ;
