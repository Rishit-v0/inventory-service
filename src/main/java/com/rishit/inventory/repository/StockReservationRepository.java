package com.rishit.inventory.repository;

import com.rishit.inventory.domain.ReservationStatus;
import com.rishit.inventory.domain.StockReservation;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.List;

public interface StockReservationRepository
        extends JpaRepository<StockReservation, Long> {

    List<StockReservation> findByOrderIdAndStatus(String orderId,
                                                  ReservationStatus status);

    List<StockReservation> findByOrderIdInAndStatus(Collection<String> orderIds,
                                                    ReservationStatus status);
}