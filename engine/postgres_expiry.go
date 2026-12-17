package main

import (
	"context"
	"database/sql"
	"strconv"
	"time"
)

const stampLayout = "2006-01-02T15:04:05.000000000"

// Follow both directions, even through protected or active runs. UNION breaks
// cycles. Stop the recursive stream before sorting so a single very large
// family cannot be materialized in the engine.
const expiryFamily = `
WITH RECURSIVE family(id) AS (
 SELECT $1::text
 UNION
 SELECT neighbor.id FROM family f CROSS JOIN LATERAL (
   SELECT r.record_key AS id FROM batuta_record r
   WHERE r.bucket='runs' AND cardinality(batuta_links_v1(r.payload))>0 AND batuta_links_v1(r.payload) && ARRAY[f.id]
   UNION ALL
   SELECT dst.record_key FROM batuta_record src
   CROSS JOIN LATERAL unnest(batuta_links_v1(src.payload)) link(id)
   JOIN batuta_record dst ON dst.bucket='runs' AND dst.record_key=link.id
   WHERE src.bucket='runs' AND src.record_key=f.id
 ) neighbor
), bounded AS MATERIALIZED (SELECT id FROM family LIMIT $2)
SELECT id, coalesce(payload->>'status' IN ` + terminalSQL + ` AND ` + expiryStamp + ` <= $3,false)
FROM bounded JOIN batuta_record ON bucket='runs' AND record_key=id
ORDER BY ` + expiryStamp + `,id`

func expiredPostgresIDs(ctx context.Context, tx *sql.Tx, cutoff time.Time, protected map[string]bool) ([]string, error) {
	until := cutoff.UTC().Format(stampLayout)
	var batch []string
	seen := map[string]bool{}
	stamp, key := "", ""
	for len(batch) < maxRunRemoval {
		rows, err := tx.QueryContext(ctx, `SELECT record_key,`+expiryStamp+` FROM batuta_record
  WHERE bucket='runs' AND payload->>'status' IN `+terminalSQL+`
  AND (`+expiryStamp+`,record_key)>($1,$2) AND `+expiryStamp+` <= $3
  ORDER BY `+expiryStamp+`,record_key LIMIT $4`, stamp, key, until, maxRunRemoval)
		if err != nil {
			return nil, err
		}
		var page []string
		for rows.Next() {
			if err := rows.Scan(&key, &stamp); err != nil {
				rows.Close()
				return nil, err
			}
			page = append(page, key)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		// One indexed probe per page handles the common independent-run case.
		linked := map[string]bool{}
		if err := postgresLinkedIDs(ctx, tx, page, linked); err != nil {
			return nil, err
		}
		for _, id := range page {
			if seen[id] || protected[id] {
				continue
			}
			if !linked[id] {
				batch = append(batch, id)
			} else {
				members, err := tx.QueryContext(ctx, expiryFamily, id, maxRunRemoval+1, until)
				if err != nil {
					return nil, err
				}
				var group []string
				eligible := true
				for members.Next() {
					var member string
					var expired bool
					if err := members.Scan(&member, &expired); err != nil {
						members.Close()
						return nil, err
					}
					eligible = eligible && expired && !protected[member] && !seen[member]
					seen[member] = true
					group = append(group, member)
				}
				if err := members.Err(); err != nil {
					return nil, err
				}
				if eligible && len(batch)+len(group) <= maxRunRemoval {
					batch = append(batch, group...)
				}
			}
			if len(batch) == maxRunRemoval {
				break
			}
		}
		if len(page) < maxRunRemoval {
			break
		}
	}
	return batch, nil
}

type expirySample struct {
	count  int
	oldest string
}

func (s expirySample) String() string {
	if s.count == 0 {
		return "0"
	}
	count := strconv.Itoa(s.count)
	if s.count > maxRunRemoval {
		count = strconv.Itoa(maxRunRemoval) + "+"
	}
	return count + " mais_antiga=" + s.oldest + "Z"
}

// Sample after releasing the writer fence. An exact count could scan the whole
// history. Include protected and oversized families so stalled cleanup is visible.
func (s *Store) retentionBacklog(ctx context.Context, cutoff time.Time) (expirySample, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var sample expirySample
	err := s.pg.db.QueryRowContext(ctx, `SELECT count(*),coalesce(min(stamp),'') FROM (
 SELECT `+expiryStamp+` AS stamp FROM batuta_record
 WHERE bucket='runs' AND payload->>'status' IN `+terminalSQL+` AND `+expiryStamp+` <= $1
 ORDER BY `+expiryStamp+`,record_key LIMIT $2) pending`, cutoff.UTC().Format(stampLayout), maxRunRemoval+1).Scan(&sample.count, &sample.oldest)
	return sample, err
}
