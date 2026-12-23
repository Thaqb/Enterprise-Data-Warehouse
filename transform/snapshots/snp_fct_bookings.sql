{% snapshot snp_fct_bookings %}

{{
    config(
      target_database='cloud-data-pipeline-projects',
      schema='snapshots',
      unique_key='lead_id',

      strategy='check',
      check_cols='all',
    )
}}

select * from {{ ref('fct_bookings') }}

{% endsnapshot %}
