-- menu_id,r_id,f_id,cuisine,price

select
menu_id::number as menu_id,
r_id::number as r_id,
f_id::number as f_id,
cuisine,
try_to_decimal(price,10,2) as price
from {{source('raw', 'MENU')}} where try_to_number(r_id) is not null and try_to_decimal(price,10,2) > 0
