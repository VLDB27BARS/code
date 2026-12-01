include(ExternalProject)
if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
endif()
find_program(HRKV_AUTORECONF autoreconf REQUIRED)
find_program(HRKV_DEPENDENCY_MAKE make REQUIRED)
find_package(Threads REQUIRED)
set(HRKV_CODEC_PREFIX "${CMAKE_CURRENT_BINARY_DIR}/codec-dependencies/install")
file(MAKE_DIRECTORY "${HRKV_CODEC_PREFIX}/include/jerasure")

# Build pinned local archives in the build tree, with no network/system install.
ExternalProject_Add(hrkv_gf_complete_build
    URL "${CMAKE_CURRENT_SOURCE_DIR}/third_party/codec/gf-complete.tar.gz"
    URL_HASH SHA256=a4491182ac4618ba8ece9ae7e19ebc57a4602ea34d1b457370699a6e5e64e1ff
    PREFIX "${CMAKE_CURRENT_BINARY_DIR}/codec-dependencies/gf-complete"
    BUILD_IN_SOURCE TRUE
    CONFIGURE_COMMAND "${HRKV_AUTORECONF}" -fi
        COMMAND "${CMAKE_COMMAND}" -E env "CC=${CMAKE_C_COMPILER}"
            <SOURCE_DIR>/configure "--prefix=${HRKV_CODEC_PREFIX}"
            --enable-static --disable-shared
    BUILD_COMMAND "${HRKV_DEPENDENCY_MAKE}" -j2
    INSTALL_COMMAND "${HRKV_DEPENDENCY_MAKE}" install
    BUILD_BYPRODUCTS "${HRKV_CODEC_PREFIX}/lib/libgf_complete.a"
    LOG_CONFIGURE TRUE LOG_BUILD TRUE LOG_INSTALL TRUE)

ExternalProject_Add(hrkv_jerasure_build
    URL "${CMAKE_CURRENT_SOURCE_DIR}/third_party/codec/jerasure.tar.gz"
    URL_HASH SHA256=d62ecc384ea9c0f03193fb78d6265f6e96928673aef0d59de12ca515370f6350
    PREFIX "${CMAKE_CURRENT_BINARY_DIR}/codec-dependencies/jerasure"
    DEPENDS hrkv_gf_complete_build
    BUILD_IN_SOURCE TRUE
    CONFIGURE_COMMAND "${HRKV_AUTORECONF}" -fi
        COMMAND "${CMAKE_COMMAND}" -E env "CC=${CMAKE_C_COMPILER}"
            "CPPFLAGS=-I${HRKV_CODEC_PREFIX}/include"
            "LDFLAGS=-L${HRKV_CODEC_PREFIX}/lib"
            <SOURCE_DIR>/configure "--prefix=${HRKV_CODEC_PREFIX}"
            --enable-static --disable-shared
    BUILD_COMMAND "${HRKV_DEPENDENCY_MAKE}" -j2
    INSTALL_COMMAND "${HRKV_DEPENDENCY_MAKE}" install
    BUILD_BYPRODUCTS "${HRKV_CODEC_PREFIX}/lib/libJerasure.a"
    LOG_CONFIGURE TRUE LOG_BUILD TRUE LOG_INSTALL TRUE)

add_library(hrkv_gf_complete STATIC IMPORTED)
set_target_properties(hrkv_gf_complete PROPERTIES
    IMPORTED_LOCATION "${HRKV_CODEC_PREFIX}/lib/libgf_complete.a")
add_library(hrkv_jerasure STATIC IMPORTED)
set_target_properties(hrkv_jerasure PROPERTIES
    IMPORTED_LOCATION "${HRKV_CODEC_PREFIX}/lib/libJerasure.a")
