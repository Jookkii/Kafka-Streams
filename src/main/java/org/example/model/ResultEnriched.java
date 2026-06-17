package org.example.model;


import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import lombok.Data;

@Data                  // Generuje automatycznie gettery, settery, equals, hashCode oraz elegancki toString()
@AllArgsConstructor    // Generuje konstruktor ze wszystkimi polami (przydatny do Twojego joina!)
@NoArgsConstructor
public class ResultEnriched {
    FirstLevelResult result;
    public String district;
    public String stationType;
}
