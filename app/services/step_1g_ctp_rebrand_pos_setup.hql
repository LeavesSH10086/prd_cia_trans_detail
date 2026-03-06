----------------------------------------------------------------------------------
-- Test:
-- beeline -f /home/ye.lu/projects/qat_lctp/prd_cia_trans_detail/app/services/step_1g_ctp_rebrand_pos_setup.hql --hivevar "BW=bw_customer_analytics2" --hivevar BATCH_START_TS=19700101000000 --hivevar NEW_BATCH_TS=20250909000000 --hivevar ENV=qat
----------------------------------------------------------------------------------

drop table if exists ${BW}.${ENV}_ctp_rb_pos_detail;

create table ${BW}.${ENV}_ctp_rb_pos_detail
as
with
    store_mapping as (
         SELECT Distinct
        Transaction_S_2019_Alternate_Site_ID AS station_id_nw,
        Transaction_Card_Details_TriangleStoreNumber AS pc_site_number
    FROM
        suncor_pos_encrypted_raw.bt9000_card_details c
    WHERE partition_batch_ts >= ${BATCH_START_TS} AND
        Transaction_Card_Details_TriangleStoreNumber is not NULL AND
        Transaction_Card_Details_TriangleStoreNumber <> "25305"
    ORDER BY
        station_id_nw
    )

    , store as (
            SELECT *
                FROM (
                SELECT DISTINCT
                    -- store_num
                    sm.pc_site_number AS storenum,
                    store_name,
                    state_province AS store_province,
                    city AS store_city,
                    store_status,
                    postal_code AS store_postal_code,
                    FSA AS store_fsa,
                    ROW_NUMBER() OVER (PARTITION BY store_num ORDER BY store_num, store_status DESC) AS rownumber
                FROM
                    bw_customer_analytics2.prd_store_lookup s
                inner join store_mapping sm
                ON s.store_num = sm.station_id_nw
                where banner_cd in ("CIR","CTP")
                ) s
            WHERE rownumber = 1
)

    , card AS (
            SELECT DISTINCT
            Transaction_S_2019_Alternate_Site_ID AS station_id_nw,
            Transaction_Sequence AS sequence,
            Transaction_Trans_Date AS transaction_date,
            Transaction_Trans_Time_HHMMSS as transaction_time,
            Shift_Number as shift_number,
            MAX(Transaction_Card_Details_TriangleStoreNumber) AS store_num,
            MAX(Transaction_Card_Details_TriangleTransactionID) AS lms_transaction_id,
            MAX(CASE WHEN Transaction_Card_Details_LoyaltyHostName = 'Triangle' THEN Transaction_Card_Details_LoyaltyCardNumber ELSE NULL END) AS loyalty_card_number,
            MAX(Transaction_Card_Details_Authorization_Response_Code) as auth_num,
            MAX(Transaction_Card_Details_TriangleTerminalNumber) AS terminal_id,
            MAX(Transaction_Card_Details_PreDiscountRBCTotal) AS asPreDiscountRBCTotal,
            MAX(Transaction_Card_Details_CTPLoyaltyPointsBase) AS CTPLoyaltyPointsBase,
            MAX(Transaction_Card_Details_Points_Redeemed_This_Sale) AS redeemed_points
            FROM
                suncor_pos_encrypted_raw.bt9000_card_details c
            WHere partition_batch_ts >= ${BATCH_START_TS}
            GROUP BY
                Transaction_S_2019_Alternate_Site_ID,
                Transaction_Sequence,
                Shift_Number,
                Transaction_Trans_Date,
                Transaction_Trans_Time_HHMMSS
    )
    , header as (
            SELECT DISTINCT
                partition_batch_ts,
                Transaction_S_2019_Alternate_Site_ID AS station_id_nw,
                Transaction_Sequence as sequence,
                Transaction_Trans_Date as transaction_date,
                Transaction_Trans_Time_HHMMSS as transaction_time,
                Shift_Number as shift_number,
                'CTP' as p_banner,
                substr(cast(Transaction_Trans_Date as string),1,6) as p_trans_monthid,
                Transaction_S_18_Description_Cash_Off as cash_off,
                Transaction_S_18_Description_Gas_Coupon as  gas_coupon,
                Transaction_S_18_Description_Gift_Certificate as gift_certificate,
                Transaction_S_18_Description_Manufacturers as  manufacturers,
                Transaction_S_18_Description_Other_Coupon as  other_coupon,
                Transaction_TotalProductsAtPrepay as prepay_amt,
                Transaction_Prepay_Status as prepay_status,
                Transaction_Terminal_Number as register_id,
                Transaction_Transaction_Start_Time as  transaction_start_time,
                Transaction_Transaction_End_Time as transaction_end_time,
                Transaction_Loyalty_ESI_Programs_Petro_Points_PointsBalanceBeforeTransaction as pp_before_txn,
                Transaction_Loyalty_ESI_Programs_Petro_Points_PointsEarned_base_Value as pp_base,
                Transaction_Loyalty_ESI_Programs_Petro_Points_PointsEarned_bonus_Value as pp_bonus,
                Transaction_number_of_times_printed as number_of_times_printed,
                Transaction_Amended_TRN_Sequence as amended_trn_sequence,
                max(Transaction_Amended_TRN_Sequence) over ( partition by  Transaction_S_2019_Alternate_Site_ID, Transaction_Sequence, Transaction_Trans_Date, Transaction_Terminal_Number,  Transaction_BT_Local_Trans_Time)  as max_amended_trn_sequence,
                max(Transaction_number_of_times_printed) over ( partition by Transaction_S_2019_Alternate_Site_ID, Transaction_Sequence, Transaction_Trans_Date, Transaction_Terminal_Number, Transaction_BT_Local_Trans_Time)  as max_number_of_times_printed
            FROM
                suncor_pos_encrypted_raw.bt9000_transaction
            WHERE  partition_batch_ts >= ${BATCH_START_TS} and
            Transaction_Linked_With_For_Transaction_Void is null  AND Transaction_Have_Completed_Transaction = 1 AND Transaction_Voided_Transaction is null
        )

    , ctp_summary as (
        SELECT
            c.loyalty_card_number,
            case
                when length(coalesce(lms_transaction_id, '')) > 18 then lms_transaction_id
                else
                    (
                        concat(
                            lpad(coalesce(cast(s.pc_site_number as string), ''), 5, '0'),
                            coalesce(register_id, ''),
                            '0000000',
                            coalesce(cast(h.sequence as string), ''),
                            coalesce(h.transaction_date, '')
                        )
                    ) ||
                    rpad('', greatest(27 - length(
                        concat(
                            lpad(coalesce(cast(s.pc_site_number as string), ''), 5, '0'),
                            coalesce(register_id, ''),
                            '0000000',
                            coalesce(cast(h.sequence as string), ''),
                            coalesce(h.transaction_date, '')
                        )
                    ), 0), '0') || 'POS'
            end as lms_transaction_id,
            p_banner,
            p_banner as banner,
            p_trans_monthid,
            h.transaction_date,
            h.transaction_time,
            'N' as ecomm_flag,
            cast(Null as string) as ecomm_order_id,
            h.sequence,
            --file_creation_date,
            auth_num,
            'NA' as ctfs_sequence_number,
            h.station_id_nw,
            cast(s.pc_site_number as string) as store_num,
            h.shift_number, --cashier_id,
            register_id as register_num,
            h.prepay_status,
            h.partition_batch_ts
        FROM card c
        RIGHT JOIN header h
        ON c.station_id_nw = h.station_id_nw
                and c.sequence = h.sequence
                and c.Transaction_Date = h.Transaction_Date
                and c.shift_number = h.shift_number
                and c.transaction_time = h.transaction_time
        LEFT JOIN store_mapping s
            on h.station_id_nw = s.station_id_nw
        WHERE
            ((max_amended_trn_sequence =  amended_trn_sequence) or  max_amended_trn_sequence is Null)
            and ((max_number_of_times_printed =  number_of_times_printed) or  max_number_of_times_printed is Null)
            and (prepay_status not in ('Prepay Cancel','Prepay Auth','Prepay Completion - Void') OR prepay_status is null)
    )

    , item_raw AS (
        SELECT DISTINCT
            partition_batch_ts,
            Transaction_S_2019_Alternate_Site_ID AS station_id_nw,
            Transaction_Trans_Date AS transaction_date,
            Transaction_Sequence AS sequence,
            Transaction_Trans_Time_HHMMSS as transaction_time,
            Shift_Number as shift_number,
            Transaction_Item_CTPSevenDigitProductNumber AS product_num,
            Transaction_Deal_Item_CTPSevenDigitProductNumber AS deal_product_num,
            Transaction_Deal_Item_DepartmentDescription,
            Transaction_Item_DepartmentDescription,
            Transaction_Deal_Item_English_Description,
            Transaction_Item_English_Description,
            Transaction_Item_Total_With_Tax AS Total_With_Tax,
            Transaction_Deal_Item_Total_With_Tax AS deal_Total_With_Tax,
            Transaction_Item_Total_Without_Tax AS Total_Without_Tax,
            Transaction_Deal_Item_Total_Without_Tax AS deal_Total_Without_Tax,
            Transaction_Item_UnModifiedPrice AS unmodified_price,
            Transaction_Deal_Item_UnModifiedPrice AS deal_unmodified_price,
            Transaction_Item_Value AS item_value,
            Transaction_Deal_Item_Value AS Deal_Item_value,
            Transaction_Item_Net AS qty,
            Transaction_Deal_Quantity AS deal_qty,
            Transaction_Item_Item_Number AS Item_Number,
            Transaction_Deal_Item_Number AS deal_Item_Number
            FROM
                suncor_pos_encrypted_raw.bt9000_item
            WHERE
             partition_batch_ts >= ${BATCH_START_TS} and
             coalesce(Transaction_Deal_Item_Total_Without_Tax,Transaction_Item_Total_Without_Tax) is not Null and
             coalesce(Transaction_Deal_Item_UnModifiedPrice,Transaction_Item_UnModifiedPrice) is not null
        )
    , item AS (
            SELECT
                sequence,
                station_id_nw,
                CAST(NULL AS BIGINT) AS register_num,
                shift_number,
                transaction_date,
                transaction_time,
                COALESCE(deal_product_num, product_num) AS product_num,
                CAST(NULL AS VARCHAR(255)) AS deal_num,
                CAST(NULL AS VARCHAR(255)) AS deal_year,
                CAST(ROUND(SUM(COALESCE(Deal_Item_value, Item_value))/100.0, 2) AS DECIMAL(10, 2)) AS ticket_unit_price_amt,
                CAST(ROUND(SUM(COALESCE(deal_unmodified_price, unmodified_price))/100.0, 2) AS DECIMAL(10, 2)) AS regular_unit_price_amt,
                CAST(ROUND(SUM(COALESCE(deal_Total_Without_Tax, Total_Without_Tax)) / (SUM(COALESCE(deal_qty, qty)) * 100.0), 2) AS DECIMAL(10, 2)) AS transaction_unit_price_amt,
                CAST(ROUND(SUM(COALESCE(deal_unmodified_price, unmodified_price)) / (SUM(COALESCE(deal_qty, qty)) * 100.0), 2) AS DECIMAL(10, 2)) AS price,
                CAST(NULL AS DECIMAL(10, 2)) AS cost,
                'N' AS ecomm_flag,
                SUM(COALESCE(deal_qty, qty)) AS quantity,
                CAST(ROUND(SUM(COALESCE(deal_Total_Without_Tax, Total_Without_Tax)) / 100.0, 2) AS DECIMAL(10, 2)) AS sales,
                CAST(ROUND(SUM(COALESCE(deal_Total_Without_Tax, Total_Without_Tax)) / 100.0, 2) AS DECIMAL(10, 2)) AS posttax_sales,
                'N' as gas_flag
            FROM item_raw
            GROUP BY
                sequence,
                shift_number,
                station_id_nw,
                transaction_date,
                transaction_time,
                COALESCE(deal_product_num, product_num)
        )

    , gas_raw AS (
            SELECT DISTINCT
                partition_batch_ts,
                Transaction_S_2019_Alternate_Site_ID AS station_id_nw,
                Transaction_Trans_Date AS transaction_date,
                Transaction_Sequence AS sequence,
                Transaction_Trans_Time_HHMMSS AS transaction_time,
                Shift_Number AS shift_number,
                Transaction_Gas_Pump AS pump,
                Transaction_Gas_Hose AS hose,
                Transaction_Gas_Grade AS grade,
                Transaction_Gas_Back_Office_Grade AS back_office_grade,
                Transaction_Gas_POS_Grade AS pos_grade,
                Transaction_Gas_Service_Type AS service_type,
                Transaction_Gas_English_Description,
                Transaction_Gas_French_Description AS french_desc,
                Transaction_Gas_VPump AS virtual_pump,
                Transaction_Gas_PrepayAmount AS PrepayAmount,
                COALESCE(Transaction_Gas_UnModifiedTotal, 0) AS UnModifiedTotal,
                ROUND(Transaction_Gas_MilliLitres / 1000.0, 2) AS litre,
                COALESCE(Transaction_Gas_UnModifiedPrice, 0) AS UnModifiedPrice,
                COALESCE(Transaction_Gas_Price, 0) AS price,
                COALESCE(Transaction_Gas_Total, 0) AS total,
                CASE
                    WHEN UPPER(Transaction_Gas_English_Description) = 'REGULAR' THEN 1
                    WHEN UPPER(Transaction_Gas_English_Description) = 'PLUS' THEN 2
                    WHEN UPPER(Transaction_Gas_English_Description) = 'SUPREME' THEN 3
                    WHEN UPPER(Transaction_Gas_English_Description) like 'SUPER%' THEN 4
                    WHEN UPPER(Transaction_Gas_English_Description) like 'ULTRA%' THEN 5
                    WHEN UPPER(Transaction_Gas_English_Description) = 'DIESEL' THEN 21
                    ELSE Transaction_Gas_Grade
                END AS product_num,
                transaction_gas_taxes_tax1_amount,
                transaction_gas_taxes_tax2_amount
            FROM
                suncor_pos_encrypted_raw.bt9000_fuel
            WHERE partition_batch_ts >= ${BATCH_START_TS} and
                  Transaction_Gas_SaleType  in ('S','C','D') AND
                  Transaction_Gas_Total > 0 AND Transaction_Gas_Total is not null
        )
    , gas AS (
            SELECT
                sequence,
                station_id_nw,
                CAST(pump as bigint) as register_num ,
                shift_number,
                transaction_date,
                transaction_time,
                product_num,
                cast(NULL as VARCHAR(255)) as deal_num ,
                cast(NULL as VARCHAR(255)) as deal_year,
                CAST(0 AS bigint) AS ticket_unit_price_amt,
                CAST(0 AS bigint) AS regular_unit_price_amt,
                CASE
                    WHEN SUM(litre) = 0 THEN NULL
                    ELSE CAST(ROUND(SUM(total)/SUM(litre),2) as DECIMAL (10 ,2 )) END as transaction_unit_price_amt ,
                CASE
                    WHEN SUM(litre)=0 THEN NULL
                    ELSE CAST(ROUND(SUM(UnModifiedTotal)/SUM(litre),2 ) as DECIMAL (10 ,2 )) END as price ,
                cast (NULL as DECIMAL (10 ,2 )) as cost ,
                'N' as ecomm_flag ,
                ROUND(SUM(litre),2 ) as quantity ,
                CAST(ROUND(SUM(COALESCE(total, 0) - COALESCE(Transaction_Gas_Taxes_TAX1_Amount, 0) - COALESCE(Transaction_Gas_Taxes_TAX2_Amount, 0)) / 100.0, 2) AS DECIMAL(10, 2)) AS sales,
                CAST (ROUND(SUM(total)/100.0 ,2 ) as DECIMAL (10 ,2 )) as posttax_sales ,-- litre*price,
                'Y' as gas_flag
            FROM gas_raw
            GROUP BY
                sequence,
                shift_number,
                station_id_nw,
                pump,
                transaction_date,
                product_num, price,
                transaction_time,
                product_num,
                price
        )

    , ctp_gas_and_item as (
            SELECT * from gas
            UNION ALL
            SELECT * from item
        )

    , ctp_sum_gas_item as (
        select
            ctp_summary.loyalty_card_number,
            ctp_summary.banner,
            ctp_summary.p_banner,
            ctp_summary.store_num, --PC storenum
            ctp_summary.sequence as pos_transaction_id,
            ctp_summary.shift_number,
            ctp_summary.register_num,
            ctp_summary.transaction_date,
            ctp_summary.transaction_time,
            ctp_summary.ecomm_flag,
            ctp_summary.ecomm_order_id,
            ctp_gas_item.product_num,
            ctp_summary.p_trans_monthid,
            ctp_summary.lms_transaction_id,
            ctp_summary.auth_num,
            ctp_summary.ctfs_sequence_number,
            'N/A' as order_cancel_ind,
            ctp_gas_item.quantity,
            ctp_gas_item.price,
            ctp_gas_item.sales,
            ctp_gas_item.posttax_sales,
            ctp_gas_item.cost,
            ctp_gas_item.gas_flag,
            ctp_gas_item.deal_num,
            ctp_gas_item.deal_year,
            ctp_gas_item.ticket_unit_price_amt,
            ctp_gas_item.regular_unit_price_amt,
            ctp_gas_item.transaction_unit_price_amt,
            ctp_summary.prepay_status,
            ctp_summary.partition_batch_ts
        from ctp_summary
        join ctp_gas_and_item ctp_gas_item
        on ctp_summary.sequence = ctp_gas_item.sequence
        and ctp_summary.station_id_nw = ctp_gas_item.station_id_nw
        and ctp_summary.transaction_date = ctp_gas_item.transaction_date
        and ctp_summary.shift_number = ctp_gas_item.shift_number
        and ctp_summary.transaction_time = ctp_gas_item.transaction_time
    ),

    ctp_pos_detail as (
        select ctp_sum_gas_item.*,
        ctp_store.store_name,
        ctp_store.store_province,
        ctp_store.store_city,
        ctp_store.store_status,
        ctp_store.store_postal_code,
        ctp_store.store_fsa
        from ctp_sum_gas_item
        left join
        store ctp_store
        on ctp_sum_gas_item.store_num = ctp_store.storenum
    )

    select * from ctp_pos_detail;