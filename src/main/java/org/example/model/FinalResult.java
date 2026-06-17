package org.example.model;

import lombok.Data;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.sql.Date;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class FinalResult {
    private String stationType;
    private String windDirection;
    private Date activityDate; // Mapuje się bezpośrednio na typ DATE w Postgresie
    private double sumPm25;
    private double sumEdgeLayer;
    private double avgPm25;
    private double avgEdgeLayer;
    private byte[] stationEveryDirHll; // Mapuje się na bytea, z którego w DB zrobimy hll
    private long measurementCount;
}