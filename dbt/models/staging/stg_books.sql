select
    book_id,
    title,
    primary_author,
    language,
    download_count,
    subject_count,
    updated_at
from {{ source('ods', 'books') }}
where title is not null
