package io.kafbat.ui.model.rbac;

import com.google.common.base.Preconditions;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;

public class PermissionParent extends ResourceSelector {

  @Override
  public void transform() {
    compiledValuePattern = Pattern.compile(value);

    if (parent != null) {
      parent.transform();
    }
  }

  @Override
  public void validate() {
    Preconditions.checkArgument(!StringUtils.isBlank(value), "the value of a parent cannot be blank");
    Preconditions.checkNotNull(resourceType, "resource cannot be null");

    if (parent != null) {
      parent.validate();
    }
  }

}
