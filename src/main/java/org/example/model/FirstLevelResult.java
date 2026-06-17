package org.example.model;

import lombok.Data;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class FirstLevelResult {
    public double avg_pm25;
    public double avg_no2;
    public double max_pm10;
    public double avg_boundarylevel;
    public double count;
}
