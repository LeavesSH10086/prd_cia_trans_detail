with
lms_points as (
SELECT record_type,
 points_detail_sequence_number,
 pointdate,
 CASE
    WHEN transdate <> '' THEN substr(transdate, 1, 10)
    ELSE substr(pointdate, 1, 10)
 END AS transaction_date,
 createdby,
 lms_bonuscode,
 pointtype,
 transactiontype,
 expiredate,
 redemptionseq,
 terminalid,
 operatorid,
 cardentry,
 transnumber,
 transactionid,
 redemptionsequence,
 cardnumber,
 adjreason,
 adjstore,
 adjsupervisor,
 adjcomments,
 CASE
    WHEN transdate <> '' THEN transdate
    ELSE pointdate
 END AS transdate,
 receiptseqid,
 banner,
 storeid,
 original_transaction_num,
 source_or_target_cardnumber,
 adjustment_application,
 points_return_sequence_number,
 original_return_receipt_seq_num,
 reportingdate,
 earnedonvalue,
 originating_transnumber,
 batch_ts,
 SUM(loyaltycurrency) OVER (PARTITION BY transnumber,originating_transnumber,lms_bonuscode)  AS loyaltycurrency
 FROM
 (
    SELECT
    t1.record_type,
    t1.detail_sequence_number AS points_detail_sequence_number,
    t1.pointdate,
    t1.createdby,
    t1.bonuscode AS lms_bonuscode,
    t1.pointtype,
    t1.loyaltycurrency,
    t1.transactiontype,
    t1.expiredate,
    t1.redemptionseq,
    t1.terminalid,
    t1.operatorid,
    t1.cardentry,
    CASE
        WHEN t1.transactiontype IN ('Return','Exchange') THEN t1.original_transaction_num
        ELSE t1.transnumber
    END AS transnumber,
    t1.transactionid,
    t1.redemptionsequence,
    t1.cardnumber,
    t1.adjreason,
    t1.adjstore,
    t1.adjsupervisor,
    t1.adjcomments,
    t1.transdate,
    t1.receiptseqid,
    t1.banner,
    t1.storeid,
    t1.original_transaction_num,
    t1.source_or_target_cardnumber,
    t1.adjustment_application,
    t1.return_sequence_number AS points_return_sequence_number,
    t1.original_return_receipt_seq_num,
    t1.reportingdate,
    t1.earnedonvalue,
    t1.originating_transnumber,
    t1.batch_ts,
    MAX(pointdate) OVER (PARTITION BY transnumber,originating_transnumber,original_transaction_num,bonuscode)  AS latest_pointdate
    FROM epsilon_lms_encrypted_raw.lms_point_detail t1
    WHERE substr(t1.partition_batch_ts,1,8) >= '20220820'
    AND t1.transactiontype IN ('Purchase','Redeem','Commit Redeem','Return','Exchange')
    AND NOT (bonuscode = '' and t1.pointtype = 'DOLLARS' AND t1.transactiontype IN ('Return','Exchange'))
    AND banner in ('CTR','PTY','CTC')
    AND transnumber = '0060122082467123540000010067'
    )t2
WHERE t2.pointdate = t2.latest_pointdate ),

purchase_points as (
SELECT * FROM lms_points t1 WHERE t1.transactiontype IN ('Purchase','Redeem','Commit Redeem')
),

return_points as (
SELECT * FROM lms_points t1 WHERE t1.transactiontype IN ('Return','Exchange')
),

points_dtl as (
SELECT
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.record_type
    ELSE t2.record_type
END AS record_type,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.points_detail_sequence_number
    ELSE t2.points_detail_sequence_number
END AS points_detail_sequence_number,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.pointdate
    ELSE t2.pointdate
END AS pointdate,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.transaction_date
    ELSE t2.transaction_date
END AS transaction_date,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.createdby
    ELSE t2.createdby
END AS createdby,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.lms_bonuscode
    ELSE t2.lms_bonuscode
END AS lms_bonuscode,

CASE
    WHEN t1.transnumber IS NOT NULL  THEN t1.pointtype
    ELSE t2.pointtype
END AS pointtype,

CASE
    WHEN t1.transnumber IS NOT NULL AND t2.transnumber IS NULL THEN t1.transactiontype
    ELSE t2.transactiontype
END AS transactiontype,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.expiredate
    ELSE t2.expiredate
END AS expiredate,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.redemptionseq
    ELSE t2.redemptionseq
END AS redemptionseq,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.terminalid
    ELSE t2.terminalid
END AS terminalid,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.operatorid
    ELSE t2.operatorid
END AS operatorid,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.cardentry
    ELSE t2.cardentry
END AS cardentry,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.transnumber
    ELSE t2.transnumber
END AS transnumber,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.transactionid
    ELSE t2.transactionid
END AS transactionid,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.redemptionsequence
    ELSE t2.redemptionsequence
END AS redemptionsequence,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.cardnumber
    ELSE t2.cardnumber
END AS cardnumber,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.adjreason
    ELSE t2.adjreason
END AS adjreason,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.adjstore
    ELSE t2.adjstore
END AS adjstore,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.adjsupervisor
    ELSE t2.adjsupervisor
END AS adjsupervisor,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.adjcomments
    ELSE t2.adjcomments
END AS adjcomments,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.transdate
    ELSE t2.transdate
END AS transdate,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.receiptseqid
    ELSE t2.receiptseqid
END AS receiptseqid,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.banner
    ELSE t2.banner
END AS banner,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.storeid
    ELSE t2.storeid
END AS storeid,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.original_transaction_num
    ELSE t2.original_transaction_num
END AS original_transaction_num,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.source_or_target_cardnumber
    ELSE t2.source_or_target_cardnumber
END AS source_or_target_cardnumber,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.adjustment_application
    ELSE t2.adjustment_application
END AS adjustment_application,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.points_return_sequence_number
    ELSE t2.points_return_sequence_number
END AS points_return_sequence_number,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.original_return_receipt_seq_num
    ELSE t2.original_return_receipt_seq_num
END AS original_return_receipt_seq_num,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.reportingdate
    ELSE t2.reportingdate
END AS reportingdate,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.earnedonvalue
    ELSE t2.earnedonvalue
END AS earnedonvalue,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.originating_transnumber
    ELSE t2.originating_transnumber
END AS originating_transnumber,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.batch_ts
    ELSE t2.batch_ts
END AS batch_ts,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.loyaltycurrency
    ELSE t2.loyaltycurrency
END AS loyaltycurrency
FROM purchase_points t1
FULL JOIN return_points t2
ON t1.transnumber = t2.transnumber AND t1.originating_transnumber = t2.originating_transnumber and t1.lms_bonuscode =  t2.lms_bonuscode
),

bonus_ref as (
SELECT distinct bonuscode,bonusstart,bonusend,keycode,cast(regexp_replace(keycode, '[^0-9]', '') AS int) AS product_tier,
        operator,keyvalue FROM  epsilon_lms_unencrypted_raw.lms_bonus_reference
        WHERE  substr(partition_batch_ts,1,8) >= '20220820'
        AND record_type = 2 AND rulestatus = 'A' AND  bonusstatus = 'A'
        AND  banner in ('CTR','PTY','CTC')
        -- AND keycode = 'BRAND'
        AND bonuscode in ('B22340001766', 'B22340001154', 'B22340000024', 'R2234PNA0003', 'B22340000438', 'CTRBASEVISA')

),

bonus_ref_product as (
SELECT bonuscode,product_tier,keycode,operator,keyvalue,MAX(product_tier)
                 OVER (PARTITION BY bonuscode) AS max_tier FROM bonus_ref
                 where product_tier IS NOT NULL

),

bonus_sku as (
SELECT t1.bonuscode, t1.keycode,
      CASE
      WHEN t1.product_tier = 1 THEN t1.keyvalue
      ELSE CONCAT(t3.qualifier,'-',t1.keyvalue)
      END AS bonus_qualifier
    FROM bonus_ref_product t1
    LEFT JOIN
    (SELECT t2.bonuscode,concat_ws('-',t2.tiers) AS qualifier FROM (
        SELECT bonuscode,
        COLLECT_LIST(keyvalue) OVER (PARTITION BY bonuscode ORDER BY product_tier ASC) AS tiers,
        RANK() OVER (PARTITION BY bonuscode ORDER BY product_tier DESC) AS rank
        FROM bonus_ref_product
        WHERE product_tier != max_tier) t2
    WHERE rank = 1)t3
    ON t1.bonuscode = t3.bonuscode
    WHERE t1.product_tier = t1.max_tier
),

bonus_ref_brand as (
SELECT bonuscode, keycode, keyvalue as bonus_qualifier
FROM bonus_ref
where keycode = 'BRAND'
),

bonus_transaction_level AS (
SELECT
    DISTINCT bonuscode,keycode1 AS keycode, bonus_qualifier
FROM(
SELECT
    bonuscode,bonus_qualifier,keycode1,special_bonuscode_flag,
    SUM(special_bonuscode_flag) OVER (PARTITION BY bonuscode) AS sp_count
FROM(
SELECT  bonuscode,
        CASE
            WHEN keycode = 'Line Item Sku' THEN lpad(keyvalue, 20, '0')
            WHEN keycode = 'Transaction Total Eligible Revenue' THEN concat_ws(' ',keycode,operator,keyvalue)
            WHEN bonuscode IN ('CTRBASEAUTO','CTRCREDAUTO') THEN '00000000000001939997'
            ELSE 'Transaction Level'
        END AS bonus_qualifier,
        CASE
            WHEN keycode = 'Line Item Sku' THEN 1
            WHEN keycode = 'Transaction Total Eligible Revenue' THEN 1
            WHEN bonuscode IN ('CTRBASEAUTO','CTRCREDAUTO') THEN 1
            ELSE 0
        END AS special_bonuscode_flag,
        CASE
            WHEN(keycode='Line Item Sku' OR keycode = 'Transaction Total Eligible Revenue')
                THEN keycode
            WHEN bonuscode IN ('CTRBASEAUTO','CTRCREDAUTO') THEN 'Labour Auto Service'
            ELSE 'Transaction Level'
        END AS keycode1
    FROM
    (SELECT t1.* FROM
    bonus_ref t1
    WHERE NOT EXISTS
    (SELECT t2.bonuscode FROM bonus_sku t2 WHERE t1.bonuscode = t2.bonuscode)
    ) t1
    WHERE NOT EXISTS
    (SELECT t5.bonuscode FROM bonus_ref_brand t5  WHERE t1.bonuscode = t5.bonuscode)
    -- LEFT JOIN
    -- bonus_ref_brand t5
    -- ON  t1.bonuscode = t5.bonuscode
    -- WHERE t5.bonuscode IS NULL
)t3

)t4
WHERE sp_count = 0 OR (sp_count >= 1 AND special_bonuscode_flag = 1)
),

bonus_ref_final as (
SELECT * FROM bonus_sku
UNION ALL
SELECT * FROM bonus_ref_brand
UNION ALL
SELECT * FROM bonus_transaction_level ),


point_detail AS (
SELECT
CASE
        WHEN pointtype = 'REDEEM' THEN 'REDEEM'
        ELSE lms_bonuscode
END AS lms_bonuscode,
pointdate,transaction_date,transnumber,transdate,originating_transnumber,
transactiontype,keycode,bonus_qualifier,loyaltycurrency,earnedonvalue,
batch_ts,createdby,pointtype,expiredate,redemptionseq,terminalid,
operatorid,cardentry,transactionid,original_transaction_num,
redemptionsequence,adjreason,adjstore,adjsupervisor,adjcomments,receiptseqid,cardnumber,
banner,storeid,source_or_target_cardnumber,adjustment_application,
points_return_sequence_number,original_return_receipt_seq_num,reportingdate,
points_detail_sequence_number
FROM points_dtl t1
LEFT JOIN bonus_ref_final t2
ON t1.lms_bonuscode = t2.bonuscode),

sales_item as (
select
pos_transaction_id,lms_transaction_id,
CASE
    WHEN product_num = 'STORE_PRODUCT' THEN receipt_product_num
    ELSE product_num
END AS sku,
loyalty_card_num,
(coalesce(item_transaction_qty, 0) + coalesce(item_return_qty, 0)) AS quantity,
item_actual_selling_price_amt  AS netcost
FROM eim_encrypted.base_ctr_sales_item_fct
WHERE  transaction_date BETWEEN '2022-08-23' AND '2022-08-24'
and lms_transaction_id = '0060122082467123540000010067'),

auto_labor_service as (
SELECT
pos_transaction_id,lms_transaction_id,
CASE
    WHEN automotive_transaction_ind = 'Y' THEN lpad('1939997',20,'0')
    ELSE lpad('1939995',20,'0')
END AS sku,
loyalty_card_num,
1 AS quantity,
CASE
    WHEN automotive_transaction_ind = 'Y' THEN shop_labour_amt
    ELSE store_labour_amt
END AS netcost
FROM eim_encrypted.base_ctr_sales_fct
WHERE  transaction_date BETWEEN '2022-08-23' AND '2022-08-24'
AND auto_service_type in ('store','shop', 'store&shop' )
and lms_transaction_id = '0060122082467123540000010067'
),

sales as (
select * from sales_item
union all
select * from auto_labor_service
),

stg_pos as (
SELECT pos_transaction_id,lms_transaction_id,lpad(sku,20,'0') AS sku,loyalty_card_num,
 SUM(quantity) AS quantity,SUM(quantity*netcost) AS netcost
 FROM sales
 GROUP BY pos_transaction_id,lms_transaction_id,sku,loyalty_card_num

),

product_dim as (
SELECT DISTINCT
CASE
    WHEN product_num = 'STORE_PRODUCT' THEN 'STORE_PRODUCT'
    ELSE lpad(product_num,20,'0')
END AS product_num,
CASE
    WHEN merch_division_cd IS NOT NULL THEN
        concat_ws('-',trim(merch_division_cd),trim(merch_lob_cd),trim(merch_bus_cat_cd),trim(merch_subcat_cd),
        trim(merch_hierarchy_fineline_cd))
    WHEN lpad(product_num,20,'0') = '00000000000001939997' THEN 'Labour Auto Service'
    WHEN lpad(product_num,20,'0') = '00000000000001939995' THEN 'Store Labour Service'
    ELSE 'Store Managed Product Number'
END AS hierarchy_level,
return_policy_period_cd,
upper(substr(regexp_replace(brand_nm, ' ', ''), 1, 20)) as BRAND_NAME_CLEAN,
brand_nm
FROM eim_unencrypted.base_ctr_product_current_dim
WHERE merch_division_cd in ('AU','FX','GS', 'HA','NM','SP')
and product_num_source_cd in ('IMS','MDM')
),

pos_detail as (
SELECT  t1.*,t2.*,
CASE
     WHEN hierarchy_level IS NOT NULL THEN hierarchy_level
     ELSE 'Store Managed Product Number'
END AS sku_category
FROM stg_pos t1
LEFT JOIN product_dim t2
ON sku = t2.product_num
),

pos_point_dtl as (
SELECT * FROM (SELECT t1.pos_transaction_id,
t1.sku,
t1.quantity,
t1.netcost,
t1.hierarchy_level,
t1.sku_category,
t2.batch_ts AS points_batch_ts,
t2.transnumber,
t2.transaction_date,
t2.transdate,
t2.lms_bonuscode,
t2.cardnumber AS loyalty_card_num,
t2. pointdate,
t2. originating_transnumber,
t2. transactiontype,
t2. keycode,
t2. bonus_qualifier,
t2. loyaltycurrency,
t2. earnedonvalue,
t2. createdby,
t2. pointtype,
t2. expiredate,
t2. redemptionseq,
t2. terminalid,
t2. operatorid,
t2. cardentry,
t2. transactionid,
t2. original_transaction_num,
t2. redemptionsequence,
t2. adjreason,
t2. adjstore,
t2. adjsupervisor,
t2. adjcomments,
t2. receiptseqid,
t2. banner,
t2. storeid,
t2. source_or_target_cardnumber,
t2. adjustment_application,
t2. points_return_sequence_number,
t2. original_return_receipt_seq_num,
t2. reportingdate,
t2. points_detail_sequence_number
FROM point_detail  t2
JOIN pos_detail t1 ON t1.lms_transaction_id = t2.originating_transnumber
WHERE NOT (t2.keycode =  'Line Item Sku' OR t2.keycode like 'Product Level%' OR t2.keycode =  'Labour Auto Service' OR t2.keycode =  'BRAND')
OR (t2.keycode IS NULL)
OR (t2.keycode =  'Line Item Sku' AND lpad(t1.sku,20,'0') = t2.bonus_qualifier)
OR (t2.keycode =  'Labour Auto Service' AND t1.sku = t2.bonus_qualifier)
OR  (t2.keycode LIKE 'Product Level%' AND SUBSTR(t1.hierarchy_level,1,LENGTH(t2.bonus_qualifier)) = t2.bonus_qualifier)
OR (t2.keycode =  'BRAND' AND t1.brand_name_clean = t2.bonus_qualifier)
)t3
),


txn_detail as (
SELECT DISTINCT transdate,transnumber,
sku,
quantity,
netcost,
ctmflag,
product_status,
originating_transnumber,linenumber  FROM (
SELECT
transdate,
MAX(transdate) OVER (PARTITION BY originating_transnumber, transnumber,sku)  AS latest_transdate,
transnumber,
sku,
quantity,
netcost,
ctmflag,
product_status,
originating_transnumber,linenumber
FROM  epsilon_lms_encrypted_raw.lms_transaction_detail
WHERE substr(partition_batch_ts,1,8) >= '20220824'
AND record_type = '02' AND LENGTH(transnumber) =28
AND substr(transnumber,1,1) = '0'
and transnumber = '0060122082467123540000010067' )t1 WHERE t1.transdate = t1.latest_transdate
),

txn_detail_final as (
SELECT
transdate,transnumber,sku,
SUM(quantity) AS quantity,SUM(quantity*netcost) AS netcost,
ctmflag,product_status,originating_transnumber FROM (SELECT
transdate,transnumber,sku,
quantity,
netcost,
ctmflag,product_status,originating_transnumber FROM
(SELECT transdate,transnumber,sku,quantity,
netcost,ctmflag,product_status,originating_transnumber,linenumber,
row_number()  OVER (PARTITION BY transnumber,originating_transnumber,sku ORDER BY linenumber)  AS first_record FROM
(SELECT
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.transdate
    ELSE t2.transdate
END AS transdate,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.transnumber
    ELSE t2.transnumber
END AS transnumber,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.sku
    ELSE t2.sku
END AS sku,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.quantity
    ELSE t2.quantity
END AS quantity,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.netcost
    ELSE t2.netcost
END AS netcost,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.ctmflag
    ELSE t2.ctmflag
END AS ctmflag,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.product_status
    ELSE t2.product_status
END AS product_status,
CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.originating_transnumber
    ELSE t2.originating_transnumber
END AS originating_transnumber,

CASE
    WHEN t1.transnumber IS NOT NULL THEN t1.linenumber
    ELSE t2.linenumber
END AS linenumber
FROM (SELECT * FROM txn_detail WHERE ctmflag ='Y') t1
FULL JOIN (SELECT * FROM txn_detail WHERE ctmflag <> 'Y') t2
ON t1.transdate = t2.transdate
AND t1.transnumber = t2.transnumber
AND t1.originating_transnumber= t2.originating_transnumber
AND t1.sku = t2.sku)t3)t4
WHERE first_record = 1)t5
GROUP BY transdate,transnumber,sku,
ctmflag,product_status,originating_transnumber),

txn_detail_p as (
SELECT  t1.*,t2.*,
CASE
     WHEN hierarchy_level IS NOT NULL THEN hierarchy_level
     ELSE 'Store Managed Product Number'
END AS sku_category
FROM txn_detail_final t1
LEFT JOIN product_dim t2
ON t1.sku = t2.product_num),

pos_point_dtl2 as (
SELECT pos_transaction_id,
sku,
quantity,
netcost,
hierarchy_level,
sku_category,
points_batch_ts,
transnumber,
transaction_date,
transdate,
lms_bonuscode,
loyalty_card_num,
pointdate,
originating_transnumber,
transactiontype,
keycode,
bonus_qualifier,
loyaltycurrency,
earnedonvalue,
createdby,
pointtype,
expiredate,
redemptionseq,
terminalid,
operatorid,
cardentry,
transactionid,
original_transaction_num,
redemptionsequence,
adjreason,
adjstore,
adjsupervisor,
adjcomments,
receiptseqid,
banner,
storeid,
source_or_target_cardnumber,
adjustment_application,
points_return_sequence_number,
original_return_receipt_seq_num,
reportingdate,
points_detail_sequence_number,
CASE
WHEN pointtype = 'REDEEM' THEN 1
WHEN lpad(sku,20,'0') = lpad('1939997',20,'0') THEN 1
WHEN lpad(sku,20,'0') = lpad('1939995',20,'0') THEN 1
WHEN ctmflag = 'N' AND product_status = 'A' THEN 0
ELSE 1
END AS ctm_coefficient FROM
(SELECT t1.*,t2.sku AS sku2,t2.transnumber AS transnumber2,t2.ctmflag,t2.product_status
FROM pos_point_dtl t1
LEFT JOIN txn_detail_p t2 ON t1.transnumber = t2.transnumber
AND t1.originating_transnumber = t2.originating_transnumber)t3
WHERE transnumber2 IS NULL OR (transnumber2 IS NOT NULL AND lpad(sku,20,'0') = sku2)
)

SELECT t2.*,
CASE
    WHEN t2.sum_netcost != 0 THEN t2.loyaltycurrency*(t2.total_netcost/t2.sum_netcost)
    ELSE 0
END AS sku_loyaltycurrency
FROM (
    SELECT t1.*,
    (t1.netcost*ctm_coefficient) AS total_netcost,
    SUM(t1.netcost*ctm_coefficient) OVER (PARTITION BY transnumber,originating_transnumber, lms_bonuscode) AS sum_netcost
    FROM pos_point_dtl2 t1 )t2