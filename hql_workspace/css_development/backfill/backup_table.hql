select p_trans_monthid, p_banner,
count(*) as total_records,
count(distinct lms_transaction_id) as total_visits,
sum(sales) as total_sales,
count(distinct loyalty_card_num) as total_loyalty
from bw_customer_analytics_preprod.prd_cia_transaction_detail
where p_banner in ('SPC', 'ATM', 'PHL')
and p_trans_monthid >= '202001'
group by p_trans_monthid, p_banner
order by p_trans_monthid, p_banner;

show partitions bw_customer_analytics_preprod.prd_cia_transaction_detail  PARTITION(p_banner='SPC', p_trans_monthid='202205')
;

ALTER TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail DROP IF EXISTS PARTITION (p_banner='SPC', p_trans_monthid='202205', p_trans_dateid='20220531') PURGE;

ALTER TABLE bw_customer_analytics_preprod.prd_cia_transaction_detail DROP IF EXISTS PARTITION (p_banner='ATM', p_trans_monthid='202205', p_trans_dateid='20220531') PURGE;