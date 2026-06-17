package org.example.model;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public class NormsWrapper {
    private List<Norm> pm25;
    // Jeśli w przyszłości będziesz mapować limity dla PM10, NO2, możesz je tu dopisać

    public List<Norm> getPm25() { return pm25; }
    public void setPm25(List<Norm> pm25) { this.pm25 = pm25; }
}