
----------------------------------------------------------------------------------
-- Table name: bw_customer_analytics.store_lookup, which
-- Primary keys: store_num, banner_cd
-- Filter fields: prt_store - Y if a store participates in loyalty program, else N
--                store_status - has the following values: 'Active', 'Closed',
--                               'Future Development', 'Inactive', 'Under Construction'
-- Source table: datavault_unencrypted.sat_store
--               datavault_unencrypted.hub_store
--               bw_customer_analytics.grp_output_exclude_stores (maintained by Rob.R)
----------------------------------------------------------------------------------
drop table bw_customer_analytics2.prd_store_lookup ;


create table bw_customer_analytics2.prd_store_lookup  as
select * from
(select store.*,
        -- case when ( (concat(exl.banner,exl.store_num) is null)
        --             or
        --             (concat(rpt.banner,rpt.store_num) is null)
        --           )
        --      and banner_cd in ('CTR', 'CTP','ATM','SPC', 'MRK', 'HUS',
        --                        'HOC', 'ATF', 'SEF', 'SRF')
        --      then 'Y'
        --      else 'N' end as prt_store,
        ROW_NUMBER() OVER (PARTITION BY store.store_num, store.sbu_cd ORDER BY store.load_ts desc) as rownumber
from
(select case when sbu_cd in ('CTR', 'CTP') then cast(a.store_num as int)
         else cast( regexp_replace(a.store_num, '[^0-9]', '')  as int)
         end as store_num,
       store_nm as store_name,
       province_nm as state_province,
       city_nm as city,
       case when a.sbu_cd = 'MKS' then 'MRK'
         else trim(sbu_cd) end as sbu_cd,
       case when a.banner_cd = 'SC' then 'SPC'
         when a.banner_cd = 'MKS' then 'MRK'
         when a.banner_cd = 'HE' then 'HOC'
         when a.banner_cd = 'SE' then 'SEF'
         when a.banner_cd = 'SR' then 'SRF'
         when a.banner_cd = 'ATM'
              and cast( regexp_replace(a.store_num, '[^0-9]', '')  as int) in (588,786,796,834,831)
              then 'ATF'
         else a.banner_cd end as banner_cd,
       store_status_cd as store_status,
       postal_cd as postal_code,
       substr(trim(postal_cd), 1, 3) as FSA,
       soft_opening_date,
       closing_date,
       load_ts,
       ROW_NUMBER() OVER (PARTITION BY banner_cd,hub_store_hk
                            ORDER BY hub_store_hk, load_ts desc) as rownumber1,
       case when trim(upper(operating_type_txt)) = 'FRANCHISE' then 'N'
            else 'Y' end as prt_store,
       trim(upper(operating_type_txt)) as operating_type_txt
    from businessvault_unencrypted.base_store_current_dim a
    where cast( substr(a.store_num, -1, 1) as int) is not null
) store
-- left join
-- bw_customer_analytics.grp_output_exclude_stores exl
-- on (store.banner_cd = exl.banner and store.store_num = cast(exl.store_num as int))
-- left join
-- (select 'MRK' as banner, store_num from businessvault_unencrypted.rpt_store_ref
--     where trim(store_operating_type_txt) = 'Franchise'
--       and iris_banner_cd = 'MKS' ) rpt
-- on (store.banner_cd = rpt.banner and store.store_num = cast(rpt.store_num as int))
) tmp
where rownumber1 = 1
;




--select * from
--(
--    select a.*,
--        case when (concat(c.banner,c.store_num) is null) then 'Y' else 'N' end as prt_store,
--        ROW_NUMBER() OVER (PARTITION BY a.store_num, a.sbu_cd ORDER BY a.hub_store_load_ts desc) as rownumber
--    from
--        (
--        select distinct
--                case when sbu_cd in ('CTR', 'CTP') then cast(a.store_num as int)
--                     else cast( regexp_replace(a.store_num, '[^0-9]', '')  as int)
--                     end as store_num,
--                b.trinametx as store_name,
--                b.tristateprovtx as state_province,
--                b.tricitytx as city,
--                case when a.sbu_cd = 'MKS' then 'MRK'
--                     else sbu_cd end as sbu_cd,
--                case when a.banner_cd = 'SC' then 'SPC'
--                     when a.banner_cd = 'MKS' then 'MRK'
--                     else a.banner_cd end as banner_cd,
--                b.ctstorestatuscl store_status,
--                b.trizippostaltx as postal_code,
--                substr(b.trizippostaltx, 1, 3) as FSA,
--                hub_store_load_ts
--        from datavault_unencrypted.hub_store as a
--         inner join
--            (select hub_store_hk, trinametx, tristateprovtx, tricitytx, ctstorestatuscl,trizippostaltx,
--                    ROW_NUMBER() OVER (PARTITION BY hub_store_hk ORDER BY hub_store_hk, sat_store_load_ts desc)
--                    as rownumber
--             from datavault_unencrypted.sat_store
--             -- where ctstorestatuscl = 'Active'
--             ) as b
--         on (a.hub_store_hk = b.hub_store_hk)
--        where rownumber = 1
--        and cast( substr(a.store_num, -1, 1) as int) is not null) a
--     left join
--        bw_customer_analytics.grp_output_exclude_stores c
--     on (a.banner_cd = c.banner and a.store_num = cast(c.store_num as int))) tmp
--where rownumber = 1;


-- SC->SPC: has 169+28 stores, first digit is 0 or 5
-- 1630 Marks stores have first digit = M


drop table bw_customer_analytics_preprod.prd_store_lookup ;


create table bw_customer_analytics_preprod.prd_store_lookup as select * from bw_customer_analytics2.prd_store_lookup ;



