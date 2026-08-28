package com.rishit.inventory.repository;

import com.rishit.inventory.domain.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    @Query(value = """
            SELECT * FROM outbox_events
            ORDER BY id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> claimBatch(@Param("batchSize") int batchSize);

    /**
     * {@code = ANY(?)} instead of {@code IN (:ids)}.
     *
     * <p>The IN form expands to one bind parameter per id, so a 500-row batch
     * produced a 500-parameter statement -- a distinct SQL text for every batch
     * size, which defeats the prepared-statement cache and forces Postgres to
     * re-plan constantly. The array form is ONE parameter and ONE plan, forever,
     * whatever the batch size.
     */
    @Modifying
    @Query(value = "DELETE FROM outbox_events WHERE id = ANY(CAST(:ids AS bigint[]))",
            nativeQuery = true)
    int deleteClaimed(@Param("ids") Long[] ids);

    /**
     * Answers "is the backlog over the threshold" WITHOUT counting the table.
     *
     * <p>The old {@code SELECT count(*)} ran a full scan of the highest-churn,
     * most-bloated table in the schema, every two seconds, plus again on every
     * Prometheus scrape. This walks the primary key index and stops at row
     * {@code threshold + 1}, so it is bounded work regardless of backlog size.
     */
    @Query(value = "SELECT EXISTS (SELECT 1 FROM outbox_events OFFSET :threshold LIMIT 1)",
            nativeQuery = true)
    boolean backlogExceeds(@Param("threshold") long threshold);

    /**
     * Cheap approximate size for dashboards only. Reads planner statistics
     * rather than the table, so it costs nothing but lags autovacuum.
     * Never use it for a correctness decision.
     */
    @Query(value = """
            SELECT COALESCE(
                (SELECT reltuples::bigint FROM pg_class WHERE relname = 'outbox_events'),
                0)
            """, nativeQuery = true)
    long approximateBacklog();
}