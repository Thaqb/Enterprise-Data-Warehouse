-- One row per listed property. An empty value means the rule is not set in Hostfully.
with properties as (
    select property_id from {{ ref('stg_hostfully__properties') }}
),

rules as (
    select * from {{ ref('stg_hostfully__property_rules') }}
)

select
    p.property_id,
    max(if(r.rule_name = 'ALLOWS_SMOKING', true, null)) as is_smoking_allowed,
    max(if(r.rule_name = 'ALLOWS_PETS', true, null)) as is_pet_friendly,
    max(if(r.rule_name = 'IS_EVENT_FRIENDLY', true, null)) as is_event_friendly,
    max(if(r.rule_name = 'IS_FAMILY_FRIENDLY', true, null)) as is_family_friendly,
    max(if(r.rule_name = 'CHILDREN_NOT_ALLOWED', false, null)) as is_children_friendly,
    max(if(r.rule_name = 'INFANT_NOT_ALLOWED', false, null)) as is_infant_friendly
from properties p
left join rules r on p.property_id = r.property_id
group by p.property_id
