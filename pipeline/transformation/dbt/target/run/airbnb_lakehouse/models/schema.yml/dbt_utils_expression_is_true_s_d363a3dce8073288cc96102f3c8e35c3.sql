select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      



select
    1
from (select * from "iceberg"."silver"."stg_listings" where review_scores_rating is not null) dbt_subquery

where not(review_scores_rating review_scores_rating between 0 and 100)


      
    ) dbt_internal_test