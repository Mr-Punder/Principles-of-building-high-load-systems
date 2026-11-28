SELECT (SELECT count(*) FROM generated_events),
       (SELECT count(*) FROM generated_events WHERE NOT acknowledged),
       (SELECT count(*) FROM processed_events),
       (SELECT coalesce(sum(total), 0) FROM duplicate_counts);
