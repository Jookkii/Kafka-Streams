package org.example.model;

import lombok.Data;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class AlertRecord {
    public String alertType;       // "INSTANT" lub "COUNTER"
    public String stationId;       // ID stacji, której dotyczy alarm
    public Instant timestamp;         // Kiedy wystąpiło zdarzenie / zaczęło się okno
    public double triggerValue;    // Wartość, która wyzwała alarm (np. 156.0 lub 3.0)
}
