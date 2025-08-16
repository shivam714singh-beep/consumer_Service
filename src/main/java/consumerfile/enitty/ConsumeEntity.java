package consumerfile.enitty;

import jakarta.persistence.*;
import lombok.Data;

@Data
@Entity
@Table(name = "service2db")
public class ConsumeEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "file_name")
    private String fileName;

    @Column(name = "file_type")
    private String fileType;

    @Column(name = "gcs_url")
    private String gcsUrl;
}
