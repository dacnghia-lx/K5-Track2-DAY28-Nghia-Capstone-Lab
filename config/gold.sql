SELECT a.id AS account_id,a.display_name,a.region,a.segment,a.credit_vnd,
       coalesce(o.n,0)::BIGINT AS confirmed_orders,
       coalesce(o.total,0)::BIGINT AS confirmed_total_vnd,
       coalesce(r.n,0)::BIGINT AS open_requests
FROM accounts a
LEFT JOIN (SELECT account_id,count(*) n,sum(amount_vnd) total
           FROM orders WHERE status IN ('confirmed','paid') GROUP BY account_id) o ON a.id=o.account_id
LEFT JOIN (SELECT account_id,count(*) n FROM credit_requests
           WHERE status='submitted' GROUP BY account_id) r ON a.id=r.account_id
ORDER BY account_id
