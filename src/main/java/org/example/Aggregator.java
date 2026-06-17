package org.example;

import org.example.model.Measure;
import org.example.model.FirstLevelResult;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;


@Getter          // Automatycznie wygeneruje getteri dla wszystkich pól
@Setter          // Automatycznie wygeneruje settery dla wszystkich pól
@NoArgsConstructor //
public class Aggregator {
    public double accum_pm25 = 0;
    public double accum_no2 = 0;
    public double max_pm10 = 0;
    public double accum_boundarylevel = 0;
    public double count = 0;

    public void add(Measure measure){
        if (measure.getPm10() > max_pm10){
            max_pm10 = measure.getPm10();
        }

        accum_boundarylevel += measure.getBoundaryLayerHeightM();
        accum_pm25 += measure.getPm25();
        accum_no2 += measure.getNo2();
        count += 1;
    }

    public FirstLevelResult result(){
        if (count == 0) {
            return new FirstLevelResult(0, 0, 0, 0,0);
        }
        double avg_pm25 = accum_pm25/count;
        double avg_no2 = accum_no2/count;
        double avg_boundary = accum_boundarylevel/count;
        return new FirstLevelResult(avg_pm25, avg_no2,max_pm10,avg_boundary,count);
    }
}
