select
    coalesce(language, 'unknown') as language,
    count(*) as books,
    sum(download_count) as downloads
from {{ ref('stg_books') }}
group by 1
order by downloads desc
