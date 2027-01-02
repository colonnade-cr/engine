require "./spec_helper"

{% if flag?(:linux) && !flag?(:static) %}
  lib LibQueryFlowSpec
    fun dlsym(handle : Void*, name : LibC::Char*) : Void*
  end

  describe "linking" do
    it "exports no methods, which large programs have too many of for GNU's linker" do
      LibQueryFlowSpec.dlsym(Pointer(Void).null, "printf").null?.should be_false
      LibQueryFlowSpec.dlsym(Pointer(Void).null, "__crystal_main").null?.should be_true
    end
  end
{% end %}
