# [CIA] detail table bug:
## STORE NUMBER WITH 4 DIGITS ADDED TO LENGTH=5 STORE NUMBERS

### example for non loyalty customers:
SPC45168010120220501000006430 
\
Store number = 5168
but labeled as 45168

### To fix the issue:

step_4_fgl_mks_prdt_issuance.py

--> Org  

store_lookup = (store
                        .join(store_mapping,
                              [store["store_num"] == store_mapping["bu_store_num"],
                               store["banner"] == store_mapping["banner"]],
                              "left")
                        .withColumn('str_storid',
                                    when(store_mapping['bu_store_num'].isNull(),
                                         concat(lit('4'), store["store_num"].cast(StringType())))
                                    .otherwise(store_mapping['ctfs_store_num']))
                        .select(store['store_num'],
                                store['store_name'],
                                store['store_province'],
                                store['store_city'],
                                store['store_status'],
                                store['store_postal_code'],
                                store['store_fsa'],
                                store["banner"],
                                col('str_storid')))

--> New

store_lookup = (store
                        .join(store_mapping,
                              [store["store_num"] == store_mapping["bu_store_num"],
                               store["banner"] == store_mapping["banner"]],
                              "left")
                        .withColumn('str_storid',
                                    when(
                                        (
                                        (store_mapping['bu_store_num'].isNull())
                                        &
                                        (str_length(store["store_num"].cast(StringType())) == lit(3))
                                         ),
                                         concat(lit('4'), store["store_num"].cast(StringType())))
                                    .when(
                                        (
                                        (store_mapping['bu_store_num'].isNull())
                                        &
                                        (str_length(store["store_num"].cast(StringType())) == lit(4))
                                        ),
                                          store["store_num"].cast(StringType()))
                                    .otherwise(store_mapping['ctfs_store_num']))
                        .select(store['store_num'],
                                store['store_name'],
                                store['store_province'],
                                store['store_city'],
                                store['store_status'],
                                store['store_postal_code'],
                                store['store_fsa'],
                                store["banner"],
                                col('str_storid')))

--> Org

             select 
                        a.store_num,
                        a.store_name,
                        a.store_province,
                        a.store_city,
                        a.store_status,
                        a.store_postal_code,
                        a.store_fsa,
                        a.banner as store_banner,
                        case when b.bu_store_num is null then concat('4', a.store_num)
                        else b.ctfs_store_num end as str_storid,
                        b.ctfs_store_num, 
                        b.bu_store_num
                        from (
                            select 
                            distinct 
                            store_num, store_name, state_province as store_province, city as store_city,
                            store_status, postal_code as store_postal_code, FSA as store_fsa, 
                            case 
                                when sbu_cd = 'CTR' and store_num = '6997' then 'PHL'
                                else banner_cd end as banner,
                            ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status) as rownumber
                            from 
                            bw_customer_analytics_preprod.prd_store_lookup
                            where   (
                                sbu_cd = 'FGL' and 
                                banner_cd in ('SPC', 'ATM', 'PHL') 
                                )
                                or (
                                sbu_cd = 'CTR' and
                                store_num = '6997'
                                )
                            )
                        as a 
                        left join 
                        ( select 
                        ctfs_store_num,  banner,
                        cast(bu_store_num as int) as bu_store_num
                        from bw_customer_analytics2.prd_ctfs_store_mapping
                        ) as b
                        on a.store_num = b.bu_store_num
                        and a.banner = b.banner
                        where a.rownumber = 1

--> New

select 
                        a.store_num,
                        a.store_name,
                        a.store_province,
                        a.store_city,
                        a.store_status,
                        a.store_postal_code,
                        a.store_fsa,
                        a.banner as store_banner,
                        case 
                            when b.bu_store_num is null and length(cast(a.store_num as string)) = 3 then concat('4', a.store_num)
                            when b.bu_store_num is null and length(cast(a.store_num as string)) = 4 then  a.store_num
                            else b.ctfs_store_num end 
                        as str_storid,
                        b.ctfs_store_num, 
                        b.bu_store_num
                        from (
                            select 
                            distinct 
                            store_num, store_name, state_province as store_province, city as store_city,
                            store_status, postal_code as store_postal_code, FSA as store_fsa, 
                            case 
                                when sbu_cd = 'CTR' and store_num = '6997' then 'PHL'
                                else banner_cd end as banner,
                            ROW_NUMBER() OVER (PARTITION BY store_num, banner_cd ORDER BY banner_cd, store_num,store_status) as rownumber
                            from 
                            bw_customer_analytics_preprod.prd_store_lookup
                            where   (
                                sbu_cd = 'FGL' and 
                                banner_cd in ('SPC', 'ATM', 'PHL') 
                                )
                                or (
                                sbu_cd = 'CTR' and
                                store_num = '6997'
                                )
                            )
                        as a 
                        left join 
                        ( select 
                        ctfs_store_num,  banner,
                        cast(bu_store_num as int) as bu_store_num
                        from bw_customer_analytics2.prd_ctfs_store_mapping
                        ) as b
                        on a.store_num = b.bu_store_num
                        and a.banner = b.banner
                        where a.rownumber = 1
