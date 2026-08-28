package com.rishit.inventory.repository;

import com.rishit.inventory.domain.InventoryStock;
import com.rishit.inventory.domain.StockBucketId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface InventoryStockRepository
        extends JpaRepository<InventoryStock, StockBucketId>{

    @Query(value = """
            SELECT COALESCE(SUM(available_quantity), 0)
            FROM inventory_stock WHERE sku = :sku
            """, nativeQuery = true)
    long totalAvailable(@Param("sku") String sku);

    List<InventoryStock> findByIdSku(String sku);
}