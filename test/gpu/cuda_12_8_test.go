// Copyright 2025 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package cuda_12_8_test tests basic CUDA workloads for CUDA 12.8.
package cuda_12_8_test

import (
	"context"
	"os"
	"testing"

	"gvisor.dev/gvisor/pkg/test/dockerutil"
	"gvisor.dev/gvisor/test/gpu/cuda"
)

var testSuiteCompatibility = map[string]cuda.Compatibility{}

var skippedTestSuites = map[string]string{}

var testCompatibility = map[string]cuda.Compatibility{
	"0_Introduction/simpleAttributes": cuda.RequiresFeatures(cuda.FeaturePersistentL2Caching),
	"0_Introduction/simpleCUDA2GL":    cuda.RequiresFeatures(cuda.FeatureGL),
	"0_Introduction/simpleP2P":        &cuda.RequiresP2P{},
	"0_Introduction/simpleTexture3D":  cuda.RequiresFeatures(cuda.FeatureGL),
	"2_Concepts_and_Techniques/EGLStream_CUDA_CrossGPU": cuda.MultiCompatibility(
		&cuda.RequiresMultiGPU{},
		&cuda.BrokenEverywhere{
			Reason: "Requires newer version of EGL libraries than Ubuntu has (eglCreateStreamKHR)",
		},
	),
	"2_Concepts_and_Techniques/EGLStream_CUDA_Interop": &cuda.BrokenEverywhere{
		Reason: "Requires newer version of EGL libraries than Ubuntu has (eglCreateStreamKHR)",
	},
	"2_Concepts_and_Techniques/FunctionPointers":           cuda.RequiresFeatures(cuda.FeatureGL),
	"2_Concepts_and_Techniques/boxFilter":                  cuda.RequiresFeatures(cuda.FeatureGL),
	"2_Concepts_and_Techniques/imageDenoising":             cuda.RequiresFeatures(cuda.FeatureGL),
	"2_Concepts_and_Techniques/particles":                  cuda.RequiresFeatures(cuda.FeatureGL),
	"2_Concepts_and_Techniques/streamOrderedAllocationP2P": &cuda.RequiresP2P{},
	"3_CUDA_Features/bf16TensorCoreGemm":                   cuda.RequiresFeatures(cuda.FeatureTensorCores),
	"3_CUDA_Features/bindlessTexture":                      cuda.RequiresFeatures(cuda.FeatureGL),
	"3_CUDA_Features/cudaCompressibleMemory":               cuda.RequiresFeatures(cuda.FeatureCompressibleMemory),
	"3_CUDA_Features/dmmaTensorCoreGemm":                   cuda.RequiresFeatures(cuda.FeatureTensorCores),
	"3_CUDA_Features/tf32TensorCoreGemm":                   cuda.RequiresFeatures(cuda.FeatureTensorCores),
	"4_CUDA_Libraries/oceanFFT":                            cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/Mandelbrot":                         cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/SobelFilter":                        cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/bicubicTexture":                     cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/bilateralFilter":                    cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/fluidsGL":                           cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/marchingCubes":                      cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/nbody":                              cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/postProcessGL":                      cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/simpleGL":                           cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/simpleVulkan":                       cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/simpleVulkanMMAP":                   cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/volumeFiltering":                    cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/volumeRender":                       cuda.RequiresFeatures(cuda.FeatureGL),
	"5_Domain_Specific/vulkanImageCUDA":                    cuda.RequiresFeatures(cuda.FeatureGL),
}

var flakyTests = map[string]struct{}{}

var exclusiveTests = map[string]struct{}{}

var alwaysSkippedTests = map[string]string{
	// TODO(zkoopmans): Enable these tests once they pass.
	"4_CUDA_Libraries/cudaNvSci":           "TODO - Debug",
	"4_CUDA_Libraries/randomFog":           "TODO - Debug; does not exit before the timeout",
	"5_Domain_Specific/simpleD3D11":        "TODO - Debug",
	"5_Domain_Specific/simpleD3D12":        "TODO - Debug",
	"5_Domain_Specific/simpleD3D11Texture": "TODO - Debug",
	"7_libNVVM/syscalls":                   "TODO - Debug",
	"7_libNVVM/cuda-shared-memory":         "TODO - Debug",
	"7_libNVVM/device-side-launch":         "TODO - Debug",

	// run_sample cannot run these samples.
	"7_libNVVM/ptxgen": "Requires an input file that run_sample does not give",
}

// TestCuda12_8 tests basic CUDA workloads for CUDA 12.8.
func TestCuda12_8(t *testing.T) {
	ctx := context.Background()
	const image = "gpu/cuda-tests-12-8"

	cudaVersion, err := dockerutil.MaxSuportedCUDAVersion(ctx, t)
	if err != nil {
		t.Fatalf("failed to get CUDA version: %v", err)
	}
	if !cudaVersion.IsAtLeast(dockerutil.MustParseCudaVersion("12.8")) {
		t.Skipf("CUDA version %s is not at least 12.8, skipping test", cudaVersion)
	}
	args := &cuda.RunCudaTestArgs{
		TestSuiteCompatibility: testSuiteCompatibility,
		SkippedTestSuites:      skippedTestSuites,
		TestCompatibility:      testCompatibility,
		FlakyTests:             flakyTests,
		ExclusiveTests:         exclusiveTests,
		AlwaysSkippedTests:     alwaysSkippedTests,
		Image:                  image,
	}
	cuda.RunCudaTests(ctx, t, args)
}

// TestMain overrides the `test.parallel` flag.
func TestMain(m *testing.M) {
	cuda.InitFlags()
	dockerutil.EnsureSupportedDockerVersion()
	os.Exit(m.Run())
}
