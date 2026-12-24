package com.eventpipeline.inventory.repository;

import com.eventpipeline.inventory.entities.InventoryItem;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface InventoryRepository extends JpaRepository<InventoryItem, String> {

    @Modifying
    @Query(value = """
            UPDATE inventory
            SET available_qty = available_qty - :qty
            WHERE product_id = :productId AND available_qty >= :qty
            """, nativeQuery = true)
    int decrementStock(@Param("productId") String productId, @Param("qty") int qty);

    @Modifying
    @Query(value = """
            UPDATE inventory
            SET available_qty = available_qty + :qty
            WHERE product_id = :productId
            """, nativeQuery = true)
    int incrementStock(@Param("productId") String productId, @Param("qty") int qty);
}
