import React from "react";
import { usePagination, DOTS } from "@/hooks/usePagination";
import Box from "@mui/joy/Box";
import Button from "@mui/joy/Button";
import IconButton, { iconButtonClasses } from "@mui/joy/IconButton";
import KeyboardArrowLeftIcon from "@mui/icons-material/KeyboardArrowLeft";
import KeyboardArrowRightIcon from "@mui/icons-material/KeyboardArrowRight";

interface PaginationProps {
  totalCount: number;
  pageSize: number;
  siblingCount?: number;
  currentPage: number;
  onPageChange: (page: number) => void;
}

export const Pagination = (props: PaginationProps) => {
  const {
    totalCount,
    pageSize,
    siblingCount = 2,
    currentPage,
    onPageChange,
  } = props;

  const paginationRange = usePagination({
    currentPage,
    totalCount,
    siblingCount,
    pageSize,
  });

  const onNext = () => {
    onPageChange(currentPage + 1);
  };

  const onPrevious = () => {
    onPageChange(currentPage - 1);
  };

  if (paginationRange.length < 2) {
    return null;
  }

  const lastPage = paginationRange[paginationRange.length - 1];
  return (
    <Box
      sx={{
        pt: 2,
        gap: 1,
        [`& .${iconButtonClasses.root}`]: { borderRadius: "50%" },
        display: "flex",
      }}
    >
      <Button
        size="sm"
        variant="outlined"
        color="neutral"
        startDecorator={<KeyboardArrowLeftIcon />}
        disabled={currentPage === 1}
        onClick={onPrevious}
      >
        Previous
      </Button>
      <Box sx={{ flex: 1 }} />
      {paginationRange.map((pageNum, i) => {
        const isPage = pageNum !== DOTS;
        const isSelected = currentPage === pageNum;
        return (
          <IconButton
            key={i} // we don't have a better key since the "..." are duplicated
            size="sm"
            variant={isPage ? (isSelected ? "soft" : "outlined") : "plain"}
            className={isSelected ? "bg-slate-200" : "bg-transparent"}
            disabled={!isPage}
            color="neutral"
            onClick={isPage ? () => onPageChange(pageNum) : undefined}
          >
            {pageNum}
          </IconButton>
        );
      })}
      <Box sx={{ flex: 1 }} />
      <Button
        size="sm"
        variant="outlined"
        color="neutral"
        endDecorator={<KeyboardArrowRightIcon />}
        onClick={onNext}
        disabled={currentPage === lastPage}
      >
        Next
      </Button>
    </Box>
  );
};
