with org as (select effective_ts, end_ts, cast( regexp_replace(organization_unit_num, '[^0-9]', '')  as int) as organization_unit_num,
    case when organization_unit_num = '0270' and sbu_cd = "FGL" then "SC"
        when organization_unit_num = '0484' and sbu_cd = "FGL" then "ATM"
        else banner_cd end as banner_cd,sbu_cd, organization_unit_status_cd, organization_unit_status_nm
from eim_unencrypted.base_organization_unit_dim
where organization_unit_type_id = 11 and substr(effective_ts, 1,10) <= '20220321' and substr(end_ts, 1,10) >= '20220321')

select org.*, lookup.store_num, lookup.banner_cd, lookup.sbu_cd, lookup.store_status from org
full join
bw_customer_analytics2.prd_store_lookup lookup
on org.organization_unit_num = lookup.store_num
where org.organization_unit_num is null or lookup.store_num is null