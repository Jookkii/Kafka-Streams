package org.example.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
public class Station {
    public String stationId;
    public String name;
    public double lat;
    public double lon;
    public String district;
    public String stationType;
}
