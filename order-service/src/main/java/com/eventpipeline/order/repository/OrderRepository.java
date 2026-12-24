package com.eventpipeline.order.repository;

import com.eventpipeline.order.entities.Order;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    @Modifying
    @Query(value = """
            UPDATE orders
            SET status = :status
            WHERE id = :orderId AND status = 'PENDING'
            """, nativeQuery = true)
    int updateStatusIfPending(@Param("orderId") UUID orderId, @Param("status") String status);
}
