with reviews_source as (
    select * from {{ ref('stg_hostfully__property_reviews_booking') }}
),

final as (
    select
        review_id,
        property_id,
        
        -- Review Date Attributes
        -- Note: No date field available in current schema
        
        -- Review scores. Maximum: overall 10, content 100, quality rating 5, work friendly 100
        review_score_value as overall_score,
        content_score_value as content_score,
        quality_rating_score_value as quality_rating_score,
        reply_score_value as reply_score,
        work_friendly_score_value as work_friendly_score,
        max_score,
        
        -- max_score is the content score's maximum, so the overall and quality percentages are too low
        round(safe_divide(review_score_value, max_score) * 100, 1) as overall_score_percentage,
        round(safe_divide(content_score_value, max_score) * 100, 1) as content_score_percentage,
        round(safe_divide(quality_rating_score_value, max_score) * 100, 1) as quality_rating_percentage,
        
        -- Flags use the same max_score: never excellent, always poor when there is a score
        case when safe_divide(review_score_value, max_score) >= 0.9 then true else false end as is_excellent_review,
        case when safe_divide(review_score_value, max_score) <= 0.5 then true else false end as is_poor_review,
        
        -- Metadata
        updated_at_utc

    from reviews_source
)

select * from final
