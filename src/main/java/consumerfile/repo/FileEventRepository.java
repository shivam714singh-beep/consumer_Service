package consumerfile.repo;

import consumerfile.enitty.ConsumeEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface FileEventRepository extends JpaRepository<ConsumeEntity, Long> {
}
