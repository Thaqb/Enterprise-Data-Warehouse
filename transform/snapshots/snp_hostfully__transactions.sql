{% snapshot snp_hostfully__transactions %}

{{
    config(
      target_database='cloud-data-pipeline-projects',
      schema='snapshots',
      unique_key='transaction_id',

      strategy='check',
      check_cols='all',
      hard_deletes='invalidate',
    )
}}

-- A payment without a current version (dbt_valid_to is null) was deleted in Hostfully
select * from {{ ref('stg_hostfully__transactions') }}

{% endsnapshot %}
