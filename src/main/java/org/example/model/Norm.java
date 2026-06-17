package org.example.model;


import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
public class Norm {
    private String level;
    private int min;
    private int max;
    private int aqi;
    private String color;
    // Gettery, settery, bezargumentowy konstruktor
}