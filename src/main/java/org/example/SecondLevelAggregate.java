package org.example;

import lombok.AccessLevel;
import org.apache.datasketches.hll.HllSketch;
import org.example.model.FinalResult;
import org.example.model.ResultEnriched;

import net.agkn.hll.HLL;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.Locale;
import com.google.common.hash.Hashing;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;


@Getter          // Automatycznie wygeneruje getteri dla wszystkich pól
@Setter          // Automatycznie wygeneruje settery dla wszystkich pól
@NoArgsConstructor
public class SecondLevelAggregate {
      final int lgK = 11; //domyślna wartość dla postresql-hll
      private String stationType;
//    station_type VARCHAR(50),
      private String windDirection;
//    wind_direction WIND_DIR,
      private LocalDate activityDate;
//    activity_date DATE,
      private double sumPm25 = 0;
//    sum_pm25 DECIMAL,
      private double sumEdgeLayer = 0;
//    sum_edge_LAYER DECIMAL,
      private double avgPm25 = 0;
//    avg_pm25 DECIMAL,
      private double avgEdgeLayer = 0;
//    avg_edge_layer DECIMAL,
      @JsonIgnore
      @Getter(AccessLevel.NONE)
      @Setter(AccessLevel.NONE)
      HLL sketch1 =  new HLL(14, 5);;;
//    station_every_dir_hll hll,
      private int measurement_count = 0;


    public void add(String key, ResultEnriched value){
        if(stationType == null){
            stationType = value.getStationType();
        }
        if(windDirection == null){
            windDirection = key.split("\\|")[1];
        }
        if(activityDate == null){
            String[] parts = key.split("_");
            activityDate = LocalDate.parse(parts[0]);
        }
        double count = value.getResult().getCount();

        sumPm25 += value.getResult().avg_pm25*count;

        sumEdgeLayer += value.getResult().getAvg_boundarylevel()*count;

        measurement_count += value.getResult().getCount();
        String stationId = key.split("_")[1].split("\\|")[0];
        long hash = Hashing.murmur3_128().hashString(stationId, StandardCharsets.UTF_8).asLong();
        sketch1.addRaw(hash);
    }

    public FinalResult result() {
        // 1. Obliczenie ostatecznych średnich
        if (measurement_count > 0) {
            this.avgPm25 = this.sumPm25 / this.measurement_count;
            this.avgEdgeLayer = this.sumEdgeLayer / this.measurement_count;
        }

        // 2. Serializacja HLL do formatu kompatybilnego z postgresql-hll
        byte[] hllBytes = sketch1.toBytes();

        // 3. Konwersja LocalDate na java.sql.Date dla Kafka Connect
        java.sql.Date sqlDate = (this.activityDate != null)
                ? java.sql.Date.valueOf(this.activityDate)
                : null;

        // 4. Zwrócenie nowego obiektu FinalResult z zaokrąglonymi wartościami BigDecimal
        return new FinalResult(
                this.stationType,
                this.windDirection,
                sqlDate,
                this.sumPm25,
                this.sumEdgeLayer,
                this.avgPm25,
                this.avgEdgeLayer,
                hllBytes,
                (long) this.measurement_count
        );
    }

    @JsonProperty("sketch1")
    public byte[] getSketch1Bytes() {
        return sketch1 != null ? sketch1.toBytes() : null;
    }
    @JsonProperty("sketch1")
    public void setSketch1Bytes(byte[] bytes) {
        if (bytes != null) {
            this.sketch1 = HLL.fromBytes(bytes);
        } else {
            this.sketch1 = null; // lub zainicjalizuj nowy obiekt HLL, jeśli tak wolisz
        }
    }
}
