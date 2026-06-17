package org.example.model;

import lombok.Data;

import java.time.Instant;


@Data
public class Measure {
    public String stationId;
    public Instant timestamp;
    public double pm25;
    public double pm10;
    public double no2;
    public double o3;
    public double co;
    public double so2;
    public double benzene;
    public double temperatureC;
    public double humidityPercent;
    public double windSpeedMs;
    public double windDirectionDeg;
    public double boundaryLayerHeightM;
}
